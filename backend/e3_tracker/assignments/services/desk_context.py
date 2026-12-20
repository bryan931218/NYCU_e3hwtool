"""Use already synchronized material. No upstream reads or marks-as-read."""
import re
import time
import unicodedata
from urllib.parse import parse_qs, urlencode, urlsplit

from ..domain.assignment_actions import assignment_hash, deadline_dates
from ..domain.deadline_parser import CHANGE, UNCHANGED
from ..domain.course_files import course_display_name, file_index, file_search_text
from ..persistence.assignment_actions import work_plans


def module_id(url, base):
    try:
        target = urlsplit(url or "")
        if (target.scheme, target.netloc, target.path) != ("https", urlsplit(base).netloc, "/mod/assign/view.php"):
            return None
        raw, = parse_qs(target.query).get("id", [])
        return int(raw) if re.fullmatch(r"[1-9]\d{0,9}", raw) else None
    except (TypeError, ValueError):
        return None


def _normalized_labels(text):
    # Handle "ＨＷ ０４", "HW-4" and "homework4" while keeping Lab 4 separate.
    value = unicodedata.normalize("NFKC", str(text or "")).casefold()
    value = re.sub(r"(?<![a-z])(?:homework|assignment|作業)(?=[\s#_.-]*\d)", "hw", value)
    value = re.sub(r"(hw|lab)[\s#_.-]*0*(\d+)", r"\1\2", value)
    return value


def _norm(text):
    return file_search_text(_normalized_labels(text))


def _keys(text):
    return set(re.findall(r"(?<![a-z])(?:hw|lab)\d+", _normalized_labels(text)))


def _related(item, text, candidates):
    title = _norm(item["title"])
    if _keys(item["title"]):
        refs = _keys(text)
        if not refs & _keys(item["title"]):
            return False
        candidates = [task for task in candidates if refs & _keys(task["title"])]
        return len(candidates) == 1 and candidates[0] is item
    return len(title) >= 4 and title in _norm(text) and sum(_norm(t["title"]) == title for t in candidates) == 1


_AUDIENCE = re.compile(r"(?:[甲乙丙丁一二三四五六七八九十A-Z0-9]{1,4}\s*[班組]|[班組]別|(?:section|group|class)\s+[A-Z0-9]{1,4}\b)", re.I)


def _note(entry, msg, text, due):
    # Never use a message to change a deadline. Keep exceptions next to the source.
    if CHANGE.search(text) and _AUDIENCE.search(text):
        if UNCHANGED.search(text) or re.search(r"延期|順延|延至|改至|改為|extend|postpon", text, re.I):
            entry["conditional"] = True
            entry["evidence"] = _snippet(msg.get("content") or msg.get("summary") or text, [
                match[0].casefold() for match in _AUDIENCE.finditer(text[:20000])][:6])
            return
    dates = deadline_dates(msg, baseline_due=due)
    if dates:
        entry["evidence"] = dates[0]["evidence"][:240]
        if len(dates) == 1 and dates[0]["time_explicit"] and not dates[0]["warnings"]:
            entry["mentioned"] = dates[0]["due_ts"]


def _snippet(value, words):
    text = " ".join(str(value or "").split())
    first = min((i for word in words if (i := text.casefold().find(word)) >= 0), default=0)
    start = max(0, first - 32)
    return ("…" if start else "") + text[start:start + 126] + ("…" if len(text) > start + 126 else "")


def desk_context(catalog, storage, username, semester, courses, *, query="", module=None):
    """Search all four sources, or collect evidence for a single verified assignment."""
    words = [key for w in _normalized_labels(query).split() if (key := _norm(w))]
    if not module and not words:
        raise ValueError("請輸入關鍵字。")
    base = catalog.base_url
    groups = {kind: [] for kind in ("tasks", "announcements", "mail", "files")}
    reminders = []
    tasks = [item for course in courses for item in course.get("assignments", [])]
    target = None

    def matches(*fields):
        value = " ".join(map(_norm, fields))
        return all((word in value if not word[-1].isdigit() else re.search(re.escape(word) + r"(?!\d)", value))
                   for word in words)

    names = {int(c["id"]): course_display_name(c["title"]) for c in courses}
    for item in tasks:
        mid = module_id(item.get("url"), base)
        if not mid:
            continue
        if module:
            if mid == module:
                target = item
        elif matches(item["title"], item["course_title"]):
            groups["tasks"].append({"title": item["title"], "course": names[int(item["course_id"])],
                                    "module": mid, "url": "/?" + urlencode({"semester": semester}) + "#assignment-" + str(mid)})
    if module:
        if not target:
            raise ValueError("請先同步這份作業。")
        key = assignment_hash(target, storage.assignment_uid)
        override = storage.personal_deadline_overrides(username).get(key) or {}
        effective_due = override.get("due_ts", target.get("due_ts"))
        plans = storage.assignment_action_records(username, work_plans)
        reminders = sorted({p["start_ts"] for p in plans.values() if p.get("uid_hash") == key
                            and p["state"] == "pending" and p["start_ts"] > time.time()
                            and p.get("due_ts") == effective_due})
    messages, incomplete = catalog.message_snapshot(username, semester, courses)
    linked_paths = set()
    for kind, entries in messages.items():
        for msg in sorted(entries, key=lambda row: row.get("updated_ts") or 0, reverse=True):
            body = (msg.get("content") or msg.get("summary") or "")[:20000]
            text = msg["title"] + " " + body
            direct = False
            if target:
                refs = {module_id(link.get("url"), base) for link in msg.get("links") or []} - {None}
                direct = module in refs
                if not direct and (refs or not _related(target, text, tasks)):
                    continue
            elif not matches(msg["course_title"], msg["title"], body):
                continue
            path = "/courses/messages?" + urlencode({"semester": semester, "tab": kind, "item": msg["key"]})
            linked_paths.add((kind, msg["key"]))
            entry = {"title": msg["title"], "course": names[msg["course_id"]], "url": path,
                     "snippet": _snippet(msg.get("content") or msg.get("summary"), words),
                     "direct": direct, "updated": msg.get("updated_ts")}
            if target and len(groups[kind]) < 6:
                _note(entry, msg, text, target.get("due_ts"))
            groups[kind].append(entry)

    library = catalog.storage.load(username, semester)
    files = file_index(library["sources"], courses, messages, base, limit=3001)
    if not library["fetched_at"] or library["error"] or library["pending"] or len(files) > 3000:
        incomplete.append("files")
    for file in files[:3000]:
        origins = file["origins"]
        fields = [file["title"], file["filename"], *(o["title"] for o in origins)]
        direct = False
        if target:
            direct = any(module_id(o["url"], base) == module for o in origins)
            associated = any((o["kind"], parse_qs(urlsplit(o["url"]).query).get("item", [""])[0]) in linked_paths
                             for o in origins if o["kind"] in messages)
            if not direct and not associated and (any(o["kind"] == "assignment" for o in origins)
                                                   or not _related(target, " ".join(fields), tasks)):
                continue
        elif not matches(file["course_title"], *fields):
            continue
        groups["files"].append({"title": file["filename"] or file["title"], "course": file["course_name"],
                                "url": file["url"], "course_id": file["course_id"], "direct": direct, "snippet": origins[0]["title"]})
    limit = 6 if module else 20
    return {"groups": {key: entries[:limit] for key, entries in groups.items()},
            "more": [key for key, entries in groups.items() if len(entries) > limit],
            "reminders": reminders[:5], "semester": semester,
            "incomplete": incomplete}
