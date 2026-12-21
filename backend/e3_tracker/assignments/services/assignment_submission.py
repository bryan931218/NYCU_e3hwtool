"""Explicit student actions on a verified Moodle assignment. No browser draft IDs."""
import hashlib
import hmac
import json
import re

from bs4 import BeautifulSoup
from flask import current_app, session

from .mobile_auth import api_call
from .moodle_api import _positive

MAX_BYTES = 15 * 1024 * 1024
MAX_TEXT = 50000
SAVE = "mod_assign_save_submission"
SUBMIT = "mod_assign_submit_for_grading"


class SubmissionError(Exception):
    """Only fixed, user-safe messages may be returned to the client."""


def _number(value):
    return int(value) if re.fullmatch(r"[0-9]{1,10}", str(value)) else 0


def _revision(client, assignment, attempt, options):
    # Bind the displayed choices to this login, assignment and version, including team changes.
    parts = [session["session_token"], client.user["username"], client.user["moodle_user_id"],
             assignment["id"], assignment["cmid"], assignment.get("name"), assignment.get("duedate"),
             assignment.get("intro"), assignment.get("activity"), assignment.get("requireallteammemberssubmit"),
             attempt.get("extensionduedate"), attempt.get("submissiongroup"), options]
    for key in ("submission", "teamsubmission"):
        sub = attempt.get(key) or {}
        parts.append([sub.get(k) for k in ("id", "attemptnumber", "timemodified", "status", "groupid")])
    key = current_app.secret_key
    return hmac.new(key.encode() if isinstance(key, str) else key,
                    json.dumps(parts, sort_keys=True).encode(), hashlib.sha256).hexdigest()


def online_answer(current):
    for plugin in current.get("plugins", []):
        if plugin.get("type") == "onlinetext":
            for field in plugin.get("editorfields", []):
                if field.get("text"):
                    if field.get("format") == 2:
                        return field["text"]
                    return BeautifulSoup(field["text"], "html.parser").get_text("\n", strip=True)
    return ""


def submission_options(client, assignment, attempt):
    info = client.site_info
    if not isinstance(info, dict):
        return None
    functions = {f.get("name") for f in info.get("functions", []) if isinstance(f, dict)}
    if (not attempt.get("submissionsenabled") or attempt.get("locked", True)
            or (attempt.get("graded") and not attempt.get("canedit"))
            or assignment.get("timelimit") or attempt.get("timelimit")
            or assignment.get("submissiondrafts") not in (0, 1)
            or assignment.get("teamsubmission") not in (0, 1)):
        return None
    team = bool(assignment["teamsubmission"])
    personal = attempt.get("submission") or {}
    current = (attempt.get("teamsubmission") or {}) if team else personal
    if team:
        group = attempt.get("submissiongroup")
        if not _positive(group) or (current and current.get("groupid") != group):
            return None
    elif attempt.get("teamsubmission"):
        return None
    state = current.get("status", "new")
    if state not in ("new", "draft", "reopened", "submitted"):
        return None
    configs = {}
    for entry in assignment.get("configs", []):
        if entry.get("subtype") == "assignsubmission":
            configs.setdefault(entry["plugin"], {})[entry["name"]] = entry.get("value")
    enabled = {kind for kind, config in configs.items() if str(config.get("enabled")) in ("1", "True")}
    if not enabled or enabled - {"file", "onlinetext", "comments"}:
        return None
    file = configs.get("file", {})
    text = configs.get("onlinetext", {})
    draft = bool(assignment["submissiondrafts"])
    statement = ""
    if assignment.get("requiresubmissionstatement"):
        statement = BeautifulSoup(assignment.get("submissionstatement") or "", "html.parser").get_text("\n", strip=True)
        if not draft or not statement:
            return None
    files = [f for plugin in current.get("plugins", []) if plugin.get("type") == "file"
             for area in plugin.get("fileareas", []) for f in area.get("files", [])]
    answer = online_answer(current)
    can_file = "file" in enabled and bool(info.get("uploadfiles"))
    can_text = "onlinetext" in enabled
    rich = any(p.get("type") == "onlinetext" and (
        any(a.get("files") for a in p.get("fileareas", []))
        or any(f.get("text") and f.get("format") != 2 for f in p.get("editorfields", [])))
        for p in current.get("plugins", []))
    can_edit = (not rich and SAVE in functions and attempt.get("canedit") and attempt.get("caneditowner")
                and (can_file or can_text) and not (state == "submitted" and draft))
    if (files and not can_file) or (answer and not can_text) or len(answer) > MAX_TEXT:
        can_edit = False
    # Moodle may wrap a plain-text answer in HTML when returning it. Submitting
    # the unchanged draft preserves formatting, but never hide embedded media.
    hidden_media = any(p.get("type") == "onlinetext" and (
        any(a.get("files") for a in p.get("fileareas", []))
        or any(f.get("format") != 2 and re.search(r"<(?:img|video|audio|iframe|object|embed|a)\b", f.get("text") or "", re.I)
               for f in p.get("editorfields", []))) for p in current.get("plugins", []))
    can_submit = (not hidden_media and draft and SUBMIT in functions and attempt.get("cansubmit")
                  and (state == "draft" or (team and client.user["moodle_user_id"] in
                       (attempt.get("submissiongroupmemberswhoneedtosubmit") or [])))
                  and (files or answer))
    if len(files) > 50 or len(answer) > MAX_TEXT or not (can_edit or can_submit):
        return None
    if draft and SUBMIT not in functions:
        return None
    opts = dict(edit=bool(can_edit), finalize=bool(can_submit), draft=draft, team=team, statement=statement,
                replace=bool(files or answer), existing_files=bool(files), file=can_file, text=can_text, total=MAX_BYTES,
                count=min(20, _number(file.get("maxfilesubmissions")) or 20),
                size=min(MAX_BYTES, _number(file.get("maxsubmissionsizebytes")) or MAX_BYTES),
                types=str(file.get("filetypeslist") or "").strip(), words=_number(text.get("wordlimit")),
                available_until=assignment.get("cutoffdate"), due=attempt.get("extensionduedate") or assignment.get("duedate"))
    opts["revision"] = _revision(client, assignment, attempt, [opts, answer, [
        [f.get(k) for k in ("filename", "filesize", "timemodified", "filepath")] for f in files]])
    return opts


def _validate_files(parts, opts):
    if len(parts) > opts["count"] or (parts and not opts["file"]):
        raise SubmissionError("檔案數量超過限制。")
    extensions = [ext for ext in re.split(r"[,\s]+", opts["types"].lower()) if ext]
    simple = extensions and all(re.fullmatch(r"\.[a-z0-9.+_-]+", ext) for ext in extensions)
    manifest = {}
    for part in parts:
        name = part.filename or ""
        if (not name.strip() or name in {".", ".."} or len(name) > 240 or re.search(r'[\x00-\x1f\x7f/\\:*?"<>|]', name)
                or name.casefold() in {n.casefold() for n in manifest}):
            raise SubmissionError("檔名重複或含有不支援的字元。")
        if simple and not name.lower().endswith(tuple(extensions)):
            raise SubmissionError("請確認檔案副檔名符合老師的要求。")
        part.stream.seek(0, 2)
        manifest[name] = part.stream.tell()
        part.stream.seek(0)
        if not 0 < manifest[name] <= opts["size"] or sum(manifest.values()) > MAX_BYTES:
            raise SubmissionError("檔案為空或超過大小限制。")
    return manifest


def _upload(client, parts, manifest):
    with client.session.post(client.base_url + "/webservice/upload.php",
            data={"token": client.user["moodle_token"], "filepath": "/"},
            files={f"file{i}": (part.filename, part.stream, "application/octet-stream") for i, part in enumerate(parts)},
            allow_redirects=False, timeout=client._timeout()) as response:
        if response.status_code != 200:
            raise SubmissionError("E3 未接受上傳，尚未送出作業。")
        rows = response.json()
    if not isinstance(rows, list) or len(rows) != len(parts):
        raise SubmissionError("E3 未收齊檔案，尚未送出作業。")
    draft = _number(rows[0].get("itemid"))
    if not draft or any(row.get("error") or row.get("filearea") != "draft" or
            _number(row.get("userid")) != client.user["moodle_user_id"] or
            _number(row.get("itemid")) != draft for row in rows) or {
            row.get("filename"): _number(row.get("filesize")) for row in rows} != manifest:
        raise SubmissionError("上傳結果與所選檔案不符，尚未送出作業。")
    return draft


def perform_submission(client, course, mid, fields, parts, read, claim):
    # Re-read policy and the student's latest attempt on both sides of a file upload.
    def snapshot():
        result = read(client, course, mid, client.user["moodle_user_id"])
        opts = result.get("submission")
        if not opts or not hmac.compare_digest(opts["revision"], fields["revision"]):
            raise SubmissionError("作業狀態或繳交規則已變更，請重新核對後再操作。")
        return opts, result

    opts, before = snapshot()
    action = fields["action"]
    if action not in ("save", "submit") or not opts["edit" if action == "save" else "finalize"]:
        raise SubmissionError("目前無法執行這項操作。")
    if fields.get("confirm") != "1" or (opts["team"] and fields.get("team") != "1"):
        raise SubmissionError("請先確認這次繳交的內容與對象。")
    if opts["statement"] and fields.get("accept") != "1":
        raise SubmissionError("請先閱讀並同意這份作業的繳交聲明。")
    text = fields.get("text", "").replace("\r\n", "\n")
    params = {}
    if action == "submit":
        if parts or text:
            raise SubmissionError("提交草稿時不能同時修改內容。")
        params["acceptsubmissionstatement"] = int(bool(opts["statement"]))
    else:
        if opts["replace"] and fields.get("replace") != "1":
            raise SubmissionError("請確認是否要取代現有繳交內容。")
        if (not parts and not text.strip()) or len(text) > MAX_TEXT or (text and not opts["text"]):
            raise SubmissionError("請依作業規定選擇檔案或輸入文字。")
        if opts["existing_files"] and not parts:
            raise SubmissionError("重新繳交時請選擇完整檔案。")
        manifest = _validate_files(parts, opts)
        if opts["text"]:
            params.update({"plugindata[onlinetext_editor][text]": text,
                           "plugindata[onlinetext_editor][format]": 2,
                           "plugindata[onlinetext_editor][itemid]": 0})
        if parts:
            params["plugindata[files_filemanager]"] = _upload(client, parts, manifest)
            client.assignments.clear()
            snapshot()
    assignment = client.assignments[course][mid]
    if not claim(assignment["id"], before.get("_group") if action == "save" else None):
        raise SubmissionError("這份作業剛剛已送出請求，請先重新核對狀態。")
    warnings = api_call(client.session, client.base_url, client.user["moodle_token"],
                        SUBMIT if action == "submit" else SAVE, assignmentid=assignment["id"],
                        step="submission", timeout=client._timeout(), **params)
    if warnings != []:
        raise SubmissionError("E3 回報繳交警告，請重新核對內容與狀態。")
    result = read(client, course, mid, client.user["moodle_user_id"])
    expected = "draft" if action == "save" and opts["draft"] else "submitted"
    confirmed = result.get("state") == expected
    if opts["team"]:
        same_group = before["_group"] == result.get("_group")
        if action == "submit" and assignment.get("requireallteammemberssubmit"):
            confirmed = result.get("personal") == "已正式提交" and not result["requires_confirmation"]
        confirmed = confirmed and same_group
    if action == "save":
        confirmed = (confirmed and len(result["files"]) == len(manifest)
                     and result["_manifest"] == manifest
                     and result.get("answer", "").split() == text.split())
        if opts["replace"] and result.get("modified") == before.get("modified"):
            confirmed = False
    elif before["_manifest"] != result["_manifest"] or before["answer"] != result["answer"]:
        confirmed = False
    if not confirmed or result.get("_warnings"):
        raise SubmissionError("尚未核對到預期的繳交結果，請按「重新核對」確認，避免重複送出。")
    return result
