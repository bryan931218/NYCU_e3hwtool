"""Bounded, read-only E3 views for the signed-in student. No remote URL input."""
import time
from urllib.parse import parse_qs, urlsplit

from bs4 import BeautifulSoup

from ..domain.course_announcements import discussion_content, discussion_summaries
from .course_insight_outline import outline_sources
from ..domain.parsing import assignment_description, feedback_element, find_due_and_status_from_assign_page
from ..domain.rich_text import feedback_format, formatted_content
from .course_announcements import news_client, AnnouncementSessionExpired
from .moodle_api import _text, _positive
from .file_preview import preview_url
from .assignment_submission import online_answer, submission_options


def _grades(client, course, owner):
    report = client.read_api("gradereport_user_get_grade_items", courseid=course, userid=owner)
    reports = report["usergrades"]
    if len(reports) != 1 or reports[0]["userid"] != owner or reports[0]["courseid"] != course:
        raise ValueError("Unexpected grade owner")
    rows = []
    for item in reports[0]["gradeitems"]:
        if any(item.get(flag) for flag in ("ishidden", "gradeishidden", "gradehiddenbydate", "gradeneedsupdate")):
            continue
        grade = _text(str(item["gradeformatted"])) if item.get("gradeformatted") is not None else ""
        feedback = _text(item.get("feedback"))
        if grade in ("", "-", "—") and not feedback:
            continue
        total = item.get("itemtype") == "course"
        rows.append({"title": "課程總成績" if total else _text(item.get("itemname"))[:250] or "評量",
                     "grade": grade[:100], "feedback": feedback[:2500], "rich_feedback": feedback_format(item.get("feedback")), "total": total,
                     "range": _text(item.get("range"))[:90]})
    return {"grades": rows}


def _quizzes(client, courses):
    allowed = {int(c["id"]): c["title"] for c in courses}
    result = client.read_api("mod_quiz_get_quizzes_by_courses", **{
        f"courseids[{i}]": key for i, key in enumerate(allowed)
    })
    rows = []
    for item in result["quizzes"]:
        cid, mid = item["course"], item["coursemodule"]
        if cid not in allowed or not _positive(mid):
            raise ValueError("Unexpected quiz course")
        if not item.get("visible", True) or not item.get("uservisible", True):
            continue
        rows.append({"course_id": cid, "course": allowed[cid], "id": mid,
                     "url": f"{client.base_url}/mod/quiz/view.php?id={mid}",
                     "title": _text(item.get("name"))[:250] or "線上測驗",
                     **{key: item[key] if _positive(item.get(key)) else None
                        for key in ("timeopen", "timeclose", "timelimit", "attempts")}})
    return {"quizzes": rows, "partial": bool(result.get("warnings"))}


def _quiz_record(client, course, mid, owner):
    # Resolve the module in this account's course. Never start or resume an attempt.
    listing = client.read_api("mod_quiz_get_quizzes_by_courses", **{"courseids[0]": course})
    quiz, = [q for q in listing["quizzes"] if q["course"] == course and q["coursemodule"] == mid
             and q.get("visible", True) and q.get("uservisible", True) and _positive(q["id"])]
    url = f"{client.base_url}/mod/quiz/view.php?id={mid}"
    intro = assignment_description('<div id="intro">' + (quiz.get("intro") or "") + '</div>', url)
    result = client.read_api("mod_quiz_get_user_attempts", quizid=quiz["id"], userid=owner,
                             status="all", includepreviews=0)
    if result.get("warnings"):
        raise ValueError("Unable to verify attempts")
    attempts = []
    for row in result["attempts"]:
        if row["userid"] != owner or row["quiz"] != quiz["id"] or row.get("preview"):
            raise ValueError("Unexpected quiz owner")
        attempts.append({k: row.get(k) for k in ("attempt", "state", "timestart", "timefinish")})
    return {"attempts": attempts, "content": intro["content"], "rich_content": intro.get("rich_content", []), "links": intro["links"]}


def _materials(client, course, *, outline=False):
    rows, sections = [], []
    kinds = {"resource": "檔案", "folder": "資料夾", "page": "網頁", "url": "連結",
             "book": "書籍", "lesson": "課程", "feedback": "回饋", "choice": "投票",
             "forum": "討論區", "workshop": "工作坊", "wiki": "共筆", "attendance": "點名"}
    if outline:
        kinds.update(assign="作業", quiz="測驗", label="說明")
    for index, section in enumerate(client.read_api("core_course_get_contents", courseid=course)):
        if not section.get("uservisible", True) or not section.get("visible", True):
            continue
        grouping = {"section": _text(section.get("name"))[:150], "section_index": index}
        if outline:
            sections.append({**grouping, "summary": _text(section.get("summary"))[:3000]})
        for module in section.get("modules", []):
            kind, mid = module.get("modname"), module.get("id")
            if (kind not in kinds or not _positive(mid) or not module.get("uservisible", True)
                    or not module.get("visible", True)):
                continue
            if kind == "label":
                text = _text(module.get("description") or module.get("name"))
                if text:
                    rows.append({**grouping, "type": "說明", "title": text[:3000]})
                continue
            if kind == "folder":
                files = [entry for entry in (module.get("contents") or [])
                         if isinstance(entry, dict) and entry.get("type") == "file"
                         and preview_url(entry.get("fileurl"), client.base_url)]
                if files:
                    for entry in files:
                        rows.append({"title": _text(entry.get("filename"))[:250] or "附件", "type": "檔案",
                                     "modified": entry.get("timemodified"),
                                     **grouping, "folder": _text(module.get("name"))[:150],
                                     "url": preview_url(entry.get("fileurl"), client.base_url)})
                    continue
            dates = [entry["timemodified"] for entry in module.get("contents") or []
                     if isinstance(entry, dict) and _positive(entry.get("timemodified"))]
            filename = next((_text(entry.get("filename"))[:250] for entry in module.get("contents") or []
                             if isinstance(entry, dict) and entry.get("type") == "file" and entry.get("filename")), "")
            rows.append({**grouping, "filename": filename if kind == "resource" else "",
                         "modified": max(dates, default=None), "title": _text(module.get("name"))[:250] or kinds[kind],
                         "type": kinds[kind], "module": mid,
                         "url": f"{client.base_url}/mod/{kind}/view.php?id={mid}"})
    return {"materials": rows, **({"sections": sections} if outline else {})}


def _members(client, course, page):
    # Only return names and course roles Moodle makes available to this user.
    size = 40
    data = client.read_api("core_enrol_get_enrolled_users", courseid=course, **{
        "options[0][name]": "limitfrom", "options[0][value]": page * size,
        "options[1][name]": "limitnumber", "options[1][value]": size + 1,
        "options[2][name]": "userfields", "options[2][value]": "id,fullname,roles",
    })
    if not isinstance(data, list):
        raise ValueError("Invalid roster")
    members = []
    for row in data[:size]:
        if row.get("deleted") or not row.get("fullname"):
            continue
        roles = [_text(r.get("name") or r.get("shortname"))[:60] for r in row.get("roles") or []]
        members.append({"name": _text(row["fullname"])[:120], "roles": list(filter(bool, roles))})
    return {"members": members, "more": len(data) > size}


def cached_module(course, mid):
    for item in course.get("assignments", []):
        parsed = urlsplit(item.get("url") or "")
        if parsed.path == "/mod/assign/view.php" and parse_qs(parsed.query).get("id") == [str(mid)]:
            return True
    return False


def assignment_snapshot(client, course, mid, owner, *, receipt_only=False):
    url = f"{client.base_url}/mod/assign/view.php?id={mid}"
    html = client.get(url)
    if receipt_only and owner is None:
        table = BeautifulSoup(html, "html.parser").select_one(".submissionstatustable")
        if table is None:
            return {"status": "無法確認繳交狀態"}
        _, _, _, status, _, modified, _ = find_due_and_status_from_assign_page(str(table))
        return {"status": status, "modified": int(modified.timestamp()) if modified else None,
                "file_count": len(table.select('a[href*="/assignsubmission_file/"]'))}
    if not receipt_only:
        intro = assignment_description(html, url)
        detail = {"content": intro["content"], "rich_content": intro.get("rich_content", []),
                  "links": intro["links"], "files": []}
    if owner is None:
        # Session login has no mobile token. Use only the student's submission table.
        _, _, _, status, grade, modified, _, feedback = find_due_and_status_from_assign_page(
            html, include_feedback=True)
        soup = BeautifulSoup(html, "html.parser")
        note = feedback_element(soup)
        if note is not None:
            detail["rich_feedback"] = formatted_content(note, limit=2500)
        table = soup.select_one(".submissionstatustable")
        if table is None:
            return {**detail, "status": "無法確認繳交狀態"}
        uploads = table.select('a[href*="/assignsubmission_file/"]')[:50]
        files = [a.get_text(strip=True)[:250] for a in uploads]
        detail["_submissions"] = [a.get("href") for a in uploads]
        return {**detail, "status": status or "無法確認繳交狀態",
                "files": files[:50], "grade": grade, "feedback": feedback,
                "modified": int(modified.timestamp()) if modified else None}
    # client.get resolved and checked this module against the course's assignment list.
    assignment = client.assignments[course][mid]
    if not _positive(assignment["id"]) or assignment["cmid"] != mid or assignment.get("course", course) != course:
        raise ValueError("Unexpected assignment")
    data = client.read_api("mod_assign_get_submission_status", assignid=assignment["id"], userid=owner)
    extra = data.get("assignmentdata") or {}
    attachments = extra.get("attachments") or {}
    if not receipt_only and (extra.get("activity") or attachments):
        html = (client._html(extra.get("activity")) + '<div class="activityattachments">'
                + client._files(attachments.get("intro"))
                + client._files(attachments.get("activity")) + "</div>")
        instructions = assignment_description('<div id="intro">' + html + '</div>', url)
        if instructions["content"] and instructions["content"] != detail["content"]:
            if detail["rich_content"] or instructions.get("rich_content"):
                def blocks(section):
                    return section.get("rich_content") or ([["p", {}, [section["content"]]]] if section["content"] else [])
                detail["rich_content"] = blocks(detail) + blocks(instructions)
            detail["content"] = "\n\n".join(filter(None, [detail["content"], instructions["content"]]))
        seen = {entry["url"] for entry in detail["links"]}
        for entry in instructions["links"]:
            if entry["url"] not in seen:
                detail["links"].append(entry)
                seen.add(entry["url"])
    attempt = data["lastattempt"]
    personal = attempt.get("submission") or {}
    team = attempt.get("teamsubmission") or {}
    if personal.get("userid", owner) != owner:
        raise ValueError("Unexpected submission owner")
    current = team or personal
    if any(part.get("assignment", assignment["id"]) != assignment["id"] for part in (team, personal)):
        raise ValueError("Unexpected submission")
    state = current.get("status")
    labels = {"submitted": "已正式提交", "draft": "草稿，尚未送出", "new": "尚未提交", "reopened": "已重新開放，請確認是否須重交"}
    uploads = [file for plugin in current.get("plugins", [])
             if plugin.get("type") == "file" for area in plugin.get("fileareas", [])
             for file in area.get("files", []) if file.get("filename")][:50]
    needs_confirmation = bool(team and owner in (attempt.get("submissiongroupmemberswhoneedtosubmit") or []))
    due = attempt.get("extensionduedate") or assignment.get("duedate")
    if receipt_only:
        if data.get("warnings") or (assignment.get("teamsubmission") and not team) or (
                not team and personal.get("userid") != owner):
            return {"status": "無法確認繳交狀態"}
        return {"state": state, "team": bool(team), "requires_confirmation": needs_confirmation,
                "modified": current.get("timemodified"), "file_count": len(uploads),
                "due": due if _positive(due) else None}
    files = [_text(file.get("filename"))[:250] for file in uploads]
    detail["_submissions"] = [file.get("fileurl") for file in uploads]
    feedback = data.get("feedback") or {}
    fields = [str(field["text"]) for p in feedback.get("plugins", [])
              for field in p.get("editorfields", []) if field.get("text")]
    comments = [_text(value) for value in fields]
    detail["rich_feedback"] = feedback_format("<br>".join(fields))
    detail["answer"] = online_answer(current)[:50000]
    answer_field = next((field for plugin in current.get("plugins", []) if plugin.get("type") == "onlinetext"
                         for field in plugin.get("editorfields", []) if field.get("text")), {})
    if answer_field.get("format") == 1:
        detail["rich_answer"] = formatted_content(BeautifulSoup(answer_field["text"], "html.parser"), limit=50000)
    detail["_manifest"] = {f["filename"]: f.get("filesize") for f in uploads}
    detail["_group"] = attempt.get("submissiongroup")
    detail["_warnings"] = bool(data.get("warnings"))
    detail["submission"] = None if data.get("warnings") else submission_options(
        client, {**assignment, "activity": extra}, attempt)
    return {**detail, "files": files[:50], "status": ("小組 · " if team else "") + labels.get(state, "無法確認繳交狀態"),
            "personal": labels.get(personal.get("status"), "待確認") if team else "",
            "modified": current.get("timemodified"), "state": state,
            "requires_confirmation": needs_confirmation, "due": due if _positive(due) else None,
            "grade": _text(feedback.get("gradefordisplay"))[:100], "feedback": "\n".join(comments)[:2500]}


def read_student_desk(base, user, courses, panel, mid=None):
    owner = user.get("moodle_user_id") if user.get("moodle_token") else None
    if user.get("moodle_token") and not _positive(owner):
        raise AnnouncementSessionExpired()
    if not owner and not user.get("moodle_session"):
        raise AnnouncementSessionExpired()
    course = int(courses[0]["id"])
    if panel == "syllabus":
        sources, failed = outline_sources(base, courses[0], [], time.monotonic() + 8)
        return {"outline": [{"title": row["location"], "content": "\n".join(row["lines"]), "url": row["url"]}
                            for row in sources], "unavailable": failed}
    if not owner and panel not in ("assignment", "receipt"):
        return {"requires_api": True}
    client = news_client(base, user, courses=courses, timeout=5, deadline=time.monotonic() + 12)
    try:
        if panel == "grades":
            return _grades(client, course, owner)
        if panel == "quizzes":
            return _quizzes(client, courses)
        if panel == "quiz":
            return _quiz_record(client, course, mid, owner)
        if panel == "page":
            url = f"{client.base_url}/mod/page/view.php?id={mid}"
            intro = assignment_description('<div id="intro">' + client.get(url) + '</div>', url)
            return {"content": intro["content"], "rich_content": intro.get("rich_content", []), "links": intro["links"]}
        if panel in ("materials", "outline"):
            return _materials(client, course, outline=panel == "outline")
        if panel == "members":
            return _members(client, course, mid)
        if panel == "forum":
            # The client verifies the forum module belongs to the supplied course.
            url = f"{client.base_url}/mod/forum/view.php?id={mid}"
            return {"threads": discussion_summaries(client.get(url), client.base_url)}
        if panel == "discussion":
            url = f"{client.base_url}/mod/forum/discuss.php?d={mid}"
            return discussion_content(client.get(url), client.base_url, page_url=url)
        if panel in ("assignment", "receipt"):
            return assignment_snapshot(client, course, mid, owner, receipt_only=panel == "receipt")
        raise ValueError("Unknown panel")
    finally:
        client.close()
