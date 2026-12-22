from copy import deepcopy
from dataclasses import dataclass, replace
from datetime import datetime
from html import unescape
import json
import re
import time
from typing import Any, Dict, List, Optional, Sequence, Set

import requests
from bs4 import BeautifulSoup

from e3_tracker.platform.constants import COURSE_LINK_RE, HEADERS, TAIPEI_TZ
from e3_tracker.assignments.services.http import apply_cookie, configure_tls, login_with_password, need_login_redirect, safe_request
from e3_tracker.assignments.domain.parsing import extract_text, find_due_and_status_from_assign_page, gather_assign_links_from_list_page, parse_due_text_to_dt
from e3_tracker.platform.utils import cleanup_debug_glob


NON_ASSIGNMENT_COURSE_IDS = frozenset({7528, 7536, 11636, 15573, 19609, 19610})
NON_ASSIGNMENT_COURSE_TITLE_MARKERS = (
    "turnitin originality",
    "主計業務探索地圖",
    "學生社團補給站",
    "性別平等教育線上課程",
    "資訊安全與個資保護教育訓練課程",
)


@dataclass
class CollectOptions:
    base_url: str
    scope: str = "assignment"
    course_id: Optional[int] = None
    include_completed: bool = False
    all_courses: bool = False
    all_courses_all_terms: bool = False
    semester_keys: Optional[Sequence[str]] = None
    username: Optional[str] = None
    password: Optional[str] = None
    moodle_session: Optional[str] = None
    moodle_token: Optional[str] = None
    moodle_user_id: Optional[int] = None
    cafile: Optional[str] = None
    insecure: bool = False
    timeout: int = 20
    debug: bool = False


def current_semester_key(now: Optional[datetime] = None) -> str:
    now = now or datetime.now(TAIPEI_TZ)
    if now.month >= 8:
        return f"{now.year - 1911}-1"
    if now.month == 1:
        return f"{now.year - 1912}-1"
    return f"{now.year - 1912}-2"


def _semester_from_key(key: Any, now: Optional[datetime] = None, label: Optional[str] = None) -> Dict[str, Any]:
    normalized = normalize_semester_keys([key])
    semester_key = normalized[0] if normalized else "other"
    current_key = current_semester_key(now)
    if semester_key == "other":
        return {
            "key": "other",
            "label": label or "其他課程",
            "sort_key": (-1, -1),
            "is_current": False,
        }
    year_text, term = semester_key.split("-", 1)
    year = int(year_text)
    term_label = {"1": "上學期", "2": "下學期", "summer": "暑期"}[term]
    term_order = {"1": 1, "2": 2, "summer": 3}[term]
    return {
        "key": semester_key,
        "label": label or f"{year} {term_label}",
        "sort_key": (year, term_order),
        "is_current": semester_key == current_key,
    }


def parse_course_semester(title: Any, now: Optional[datetime] = None) -> Dict[str, Any]:
    text = str(title or "").strip()
    current_key = current_semester_key(now)
    year: Optional[int] = None
    term: Optional[str] = None

    roc_match = re.search(
        r"(?<!\d)(?:[\[【(（]\s*)?(\d{2,3})(?!\d)\s*(上|下|暑)(?:學期)?\s*(?:[\]】)）])?",
        text,
        re.IGNORECASE,
    )
    if roc_match:
        year = int(roc_match.group(1))
        term = {"上": "1", "下": "2", "暑": "summer"}.get(roc_match.group(2))
    if year is None:
        academic_match = re.search(
            r"(?<!\d)(\d{2,3})\s*學年度\s*(?:第\s*)?([12])\s*學期",
            text,
            re.IGNORECASE,
        )
        if academic_match:
            year = int(academic_match.group(1))
            term = academic_match.group(2)
    if year is None:
        roc_season_match = re.search(
            r"(?<!\d)(?:[\[【(（]\s*)?(\d{2,3})(?!\d)\s*(Fall|Autumn|Spring|Summer)\b",
            text,
            re.IGNORECASE,
        )
        if roc_season_match:
            year = int(roc_season_match.group(1))
            season = roc_season_match.group(2).lower()
            term = "1" if season in {"fall", "autumn"} else ("2" if season == "spring" else "summer")
    if year is None:
        numeric_match = re.search(r"(?<!\d)(\d{2,3})\s*[-/]\s*([12])(?!\d)", text)
        if numeric_match:
            year = int(numeric_match.group(1))
            term = numeric_match.group(2)
    if year is None:
        numeric_match = re.search(r"(?<!\d)(\d{2,3})\s*[_]\s*([12])(?!\d)", text)
        if numeric_match:
            year = int(numeric_match.group(1))
            term = numeric_match.group(2)
    if year is None:
        compact_match = re.search(r"(?<!\d)(\d{3})([12])(?!\d)", text)
        if compact_match:
            year = int(compact_match.group(1))
            term = compact_match.group(2)
    if year is None:
        zh_numeric_match = re.search(r"(?<!\d)(\d{2,3})\s*年\s*(?:第\s*)?([12])\s*學期", text)
        if zh_numeric_match:
            year = int(zh_numeric_match.group(1))
            term = zh_numeric_match.group(2)
    if year is None:
        western_match = re.search(r"(?<!\d)(20\d{2})\s*[-/]?\s*(Fall|Autumn|Spring|Summer)\b", text, re.IGNORECASE)
        if western_match:
            calendar_year = int(western_match.group(1))
            season = western_match.group(2).lower()
            year = calendar_year - 1911 if season in {"fall", "autumn"} else calendar_year - 1912
            term = "1" if season in {"fall", "autumn"} else ("2" if season == "spring" else "summer")

    if year is None or term is None:
        return {
            "key": "other",
            "label": "其他課程",
            "sort_key": (-1, -1),
            "is_current": False,
        }

    term_label = {"1": "上學期", "2": "下學期", "summer": "暑期"}[term]
    key = f"{year}-{term}"
    term_order = {"1": 1, "2": 2, "summer": 3}[term]
    return {
        "key": key,
        "label": f"{year} {term_label}",
        "sort_key": (year, term_order),
        "is_current": key == current_key,
    }


def _course_semester(course: Dict[str, Any], now: Optional[datetime] = None) -> Dict[str, Any]:
    title_semester = parse_course_semester(course.get("title"), now)
    # Explicit title markers correct legacy caches that guessed the selected term.
    # X does not identify an upper/lower/summer term, so do not guess one.
    if title_semester["key"] != "other" or re.match(
        r"^\s*[\[【(（]?\s*\d{3}[Xx](?=[.\s\]】)）]|$)", str(course.get("title") or "")
    ):
        return title_semester
    existing_keys = normalize_semester_keys([course.get("semester_key")])
    if existing_keys and existing_keys[0] != "other":
        existing_label = str(course.get("semester_label") or "").strip() or None
        return _semester_from_key(existing_keys[0], now, existing_label)
    return title_semester


def normalize_semester_keys(value: Any) -> List[str]:
    if isinstance(value, str):
        value = [value]
    if not isinstance(value, (list, tuple, set)):
        return []
    normalized: List[str] = []
    for item in value:
        key = str(item or "").strip().lower()
        if key != "other" and not re.fullmatch(r"\d{2,3}-(?:1|2|summer)", key):
            continue
        if key not in normalized:
            normalized.append(key)
    return normalized[:12]


def normalize_semester_selection(value: Any) -> List[str]:
    """Normalize the user-facing semester filter to zero or one key."""
    return normalize_semester_keys(value)[:1]


def _is_non_assignment_course(course_id: Any, title: Any) -> bool:
    try:
        normalized_id = int(course_id)
    except (TypeError, ValueError):
        normalized_id = None
    if normalized_id in NON_ASSIGNMENT_COURSE_IDS:
        return True
    normalized_title = unescape(str(title or "")).strip().lower()
    return any(marker in normalized_title for marker in NON_ASSIGNMENT_COURSE_TITLE_MARKERS)


def _semester_catalog(courses: Sequence[Dict[str, Any]], now: Optional[datetime] = None) -> List[Dict[str, Any]]:
    grouped: Dict[str, Dict[str, Any]] = {}
    for course in courses:
        semester = _course_semester(course, now)
        course.update(semester_key=semester["key"], semester_label=semester["label"])
        entry = grouped.setdefault(
            semester["key"],
            {
                "key": semester["key"],
                "label": semester["label"],
                "course_count": 0,
                "is_current": semester["is_current"],
                "sort_key": semester["sort_key"],
            },
        )
        entry["course_count"] += 1
    ordered = sorted(grouped.values(), key=lambda item: item["sort_key"], reverse=True)
    for item in ordered:
        item.pop("sort_key", None)
    return ordered


def annotate_result_semesters(
    result: Optional[Dict[str, Any]],
    *,
    selected_keys: Optional[Sequence[str]] = None,
) -> Optional[Dict[str, Any]]:
    if not isinstance(result, dict):
        return result
    courses = result.get("courses")
    if not isinstance(courses, list):
        courses = []
    valid_courses: List[Dict[str, Any]] = []
    course_by_id: Dict[int, Dict[str, Any]] = {}
    for course in courses:
        if not isinstance(course, dict):
            continue
        try:
            course_id = int(course.get("id"))
        except (TypeError, ValueError):
            continue
        title_text = str(course.get("title") or "").strip()
        if len(title_text) > 300 or _is_non_assignment_course(course_id, title_text):
            continue
        valid_courses.append(course)
        course_by_id[course_id] = course
        if not isinstance(course.get("assignments"), list):
            course["assignments"] = []
    courses = valid_courses
    valid_all_assignments: List[Dict[str, Any]] = []
    signatures_by_course = {}
    for item in result.get("all_assignments") or []:
        if not isinstance(item, dict):
            continue
        try:
            course_id = int(item.get("course_id"))
        except (TypeError, ValueError):
            continue
        if course_id <= 1 and course_id not in course_by_id:
            continue
        if _is_non_assignment_course(course_id, item.get("course_title")):
            continue
        valid_all_assignments.append(item)
        course = course_by_id.get(course_id)
        if course is None:
            course = {
                "id": course_id,
                "title": str(item.get("course_title") or f"Course {course_id}"),
                "url": str(item.get("course_url") or ""),
                "semester_key": item.get("semester_key"),
                "semester_label": item.get("semester_label"),
                "assignments": [],
            }
            courses.append(course)
            course_by_id[course_id] = course
        assignments = course["assignments"]
        signature = (str(item.get("url") or ""), str(item.get("title") or ""), item.get("due_ts"))
        if course_id not in signatures_by_course:
            signatures_by_course[course_id] = {
                (str(saved.get("url") or ""), str(saved.get("title") or ""), saved.get("due_ts"))
                for saved in assignments
                if isinstance(saved, dict)
            }
        existing_signatures = signatures_by_course[course_id]
        if signature not in existing_signatures:
            assignments.append(deepcopy(item))
            existing_signatures.add(signature)
    result["courses"] = courses
    result["all_assignments"] = valid_all_assignments
    cleaned_errors: List[Dict[str, Any]] = []
    for error in result.get("errors") or []:
        if not isinstance(error, dict):
            continue
        try:
            error_course_id = int(error.get("course_id"))
        except (TypeError, ValueError):
            error_course_id = None
        message = str(error.get("message") or "")
        if error_course_id is not None and error_course_id <= 1:
            continue
        if _is_non_assignment_course(error_course_id, error.get("course_title")):
            continue
        if "取得作業列表失敗" in message and ("404" in message or "Not Found" in message):
            continue
        cleaned_errors.append(error)
    result["errors"] = cleaned_errors
    result_selected_hint = normalize_semester_selection(result.get("selected_semesters"))
    selected_hint = normalize_semester_selection(selected_keys)
    if not selected_hint:
        selected_hint = result_selected_hint
    previous_semesters = {str(course.get("id")): course.get("semester_key") for course in courses}
    catalog = _semester_catalog([course for course in courses if isinstance(course, dict)])
    corrected_keys = set()
    for course in courses:
        before, after = previous_semesters[str(course.get("id"))], course["semester_key"]
        if before and before != after:
            corrected_keys.update((before, after))
    course_semesters = {
        str(course.get("id")): (course.get("semester_key"), course.get("semester_label"))
        for course in courses
        if isinstance(course, dict)
    }
    for item in result.get("all_assignments") or []:
        if not isinstance(item, dict):
            continue
        key, label = course_semesters.get(str(item.get("course_id")), (None, None))
        if not key:
            semester = parse_course_semester(item.get("course_title"))
            key, label = semester["key"], semester["label"]
        item["semester_key"] = key
        item["semester_label"] = label
    if not isinstance(result.get("available_semesters"), list) or (not result.get("available_semesters") and catalog):
        result["available_semesters"] = catalog
    else:
        # Keep catalog entries for unloaded semesters, but repair affected counts.
        entries = {entry["key"]: entry for entry in result["available_semesters"]
                   if isinstance(entry, dict) and normalize_semester_keys([entry.get("key")])}
        for key in corrected_keys:
            entries.pop(key, None)
        for entry in catalog:
            if entry["key"] in corrected_keys or entry["key"] not in entries:
                entries[entry["key"]] = entry
        result["available_semesters"] = sorted(
            entries.values(), key=lambda entry: _semester_from_key(entry["key"])["sort_key"], reverse=True,
        )
    available_keys = {item["key"] for item in catalog}
    selected = [key for key in selected_hint if key in available_keys]
    if not selected:
        current_key = current_semester_key()
        selected = (
            [current_key]
            if any(item["key"] == current_key for item in catalog)
            else [item["key"] for item in catalog[:1]]
        )
    result["selected_semesters"] = selected
    return result


def _extract_moodle_sesskey(html_text: str) -> Optional[str]:
    if not html_text:
        return None
    decoded_html = unescape(html_text)
    patterns = (
        r'"sesskey"\s*:\s*"([^"\\]+)"',
        r"'sesskey'\s*:\s*'([^'\\]+)'",
        r"data-sesskey\s*=\s*[\"']([^\"']+)[\"']",
        r"[?&]sesskey=([A-Za-z0-9_-]+)",
    )
    for pattern in patterns:
        match = re.search(pattern, decoded_html, re.IGNORECASE)
        if match:
            return unescape(match.group(1)).strip()
    soup = BeautifulSoup(decoded_html, "html.parser")
    sesskey_input = soup.find("input", attrs={"name": "sesskey"})
    if sesskey_input and sesskey_input.get("value"):
        return str(sesskey_input["value"]).strip()
    return None


def _merge_course(
    found: Dict[int, Dict[str, Any]],
    *,
    course_id: Any,
    title: Any,
    url: Any,
    base_url: str,
) -> None:
    try:
        cid = int(course_id)
    except (TypeError, ValueError):
        return
    # Moodle reserves course id 1 for the site/front page. Calendar widgets often
    # link to it, but it is not an enrolled course and has no assignment endpoint.
    if cid <= 1:
        return
    normalized_title = unescape(str(title or "")).strip()
    if _is_non_assignment_course(cid, normalized_title):
        return
    if len(normalized_title) > 300:
        return
    normalized_url = str(url or "").strip()
    if not normalized_url:
        normalized_url = f"{base_url.rstrip('/')}/course/view.php?id={cid}"
    elif not normalized_url.startswith("http"):
        normalized_url = base_url.rstrip("/") + "/" + normalized_url.lstrip("/")
    existing = found.get(cid)
    if existing and len(str(existing.get("title") or "")) > len(normalized_title):
        return
    found[cid] = {
        **(existing or {}),
        "id": cid,
        "title": normalized_title or (str(existing.get("title")) if existing else f"Course {cid}"),
        "url": normalized_url,
    }


def _gather_timeline_courses(
    sess: requests.Session,
    base_url: str,
    sesskey: str,
    *,
    timeout: int,
    deadline: Optional[float] = None,
) -> List[Dict[str, Any]]:
    found: Dict[int, Dict[str, Any]] = {}

    def collect_payload(payload: Any) -> None:
        if not isinstance(payload, list):
            return
        for result in payload:
            if not isinstance(result, dict) or result.get("error"):
                continue
            data = result.get("data")
            if isinstance(data, str):
                try:
                    data = json.loads(data)
                except (TypeError, ValueError):
                    continue
            if isinstance(data, dict):
                courses = data.get("courses") or []
            elif isinstance(data, list):
                courses = data
            else:
                courses = []
            for course in courses:
                if not isinstance(course, dict):
                    continue
                course_id = course.get("id") or course.get("courseid")
                _merge_course(
                    found,
                    course_id=course_id,
                    title=(
                        course.get("fullname")
                        or course.get("displayname")
                        or course.get("fullnamedisplay")
                        or course.get("shortname")
                    ),
                    url=course.get("viewurl") or course.get("url"),
                    base_url=base_url,
                )
                if str(course_id).isdecimal() and int(course_id) in found:
                    entry = found[int(course_id)]
                    semester = parse_course_semester(course.get("shortname"))
                    if semester["key"] != "other" and _course_semester(entry)["key"] == "other":
                        entry.update(semester_key=semester["key"], semester_label=semester["label"])

    def call_ajax(method_name: str, args: Dict[str, Any]) -> None:
        remaining = deadline - time.monotonic() if deadline is not None else timeout
        if remaining <= 0:
            return
        endpoint = f"{base_url.rstrip('/')}/lib/ajax/service.php?sesskey={sesskey}"
        response = safe_request(
            sess,
            "POST",
            endpoint,
            headers={**HEADERS, "Accept": "application/json", "Content-Type": "application/json"},
            json=[{"index": 0, "methodname": method_name, "args": args}],
            timeout=min(timeout, remaining),
        )
        collect_payload(response.json())

    timeline_method = "core_course_get_enrolled_courses_by_timeline_classification"
    common_args = {"offset": 0, "limit": 0, "sort": "fullname"}
    try:
        call_ajax(timeline_method, {**common_args, "classification": "allincludinghidden"})
    except Exception:
        pass
    if found:
        if deadline is not None:
            current = current_semester_key()
            if not any(_course_semester(course)["key"] not in {current, "other"} for course in found.values()):
                try:
                    call_ajax(timeline_method, {**common_args, "classification": "past"})
                except Exception:
                    pass
        return list(found.values())

    for classification in ("all", "past", "inprogress", "future", "hidden"):
        try:
            call_ajax(timeline_method, {**common_args, "classification": classification})
        except Exception:
            continue

    try:
        call_ajax(
            "core_course_get_recent_courses",
            {"userid": 0, "limit": 0, "offset": 0, "sort": "fullname"},
        )
    except Exception:
        pass
    return list(found.values())


def _gather_embedded_courses(html_text: str, base_url: str, *, allow_unmarked: bool = False) -> List[Dict[str, Any]]:
    if not html_text:
        return []
    found: Dict[int, Dict[str, Any]] = {}
    soup = BeautifulSoup(html_text, "html.parser")
    for attr_name in ("data-course-id", "data-courseid"):
        for element in soup.find_all(attrs={attr_name: True}):
            title = (
                element.get("data-course-name")
                or element.get("data-fullname")
                or element.get("aria-label")
                or extract_text(element)
            )
            if not allow_unmarked and parse_course_semester(title)["key"] == "other":
                continue
            _merge_course(
                found,
                course_id=element.get(attr_name),
                title=title,
                url=None,
                base_url=base_url,
            )

    decoded_html = unescape(html_text)
    json_course_pattern = re.compile(
        r'["\'](?:id|courseid)["\']\s*:\s*["\']?(\d+)["\']?'
        r'.{0,600}?["\'](?:fullname|displayname|shortname)["\']\s*:\s*["\']([^"\']+)',
        re.IGNORECASE | re.DOTALL,
    )
    for match in json_course_pattern.finditer(decoded_html):
        title = match.group(2).replace(r"\/", "/")
        if not allow_unmarked and parse_course_semester(title)["key"] == "other":
            continue
        _merge_course(
            found,
            course_id=match.group(1),
            title=title,
            url=None,
            base_url=base_url,
        )
    return list(found.values())


def gather_my_courses(
    sess: requests.Session,
    base_url: str,
    *,
    timeout: int = 20,
    only_current_term: bool = True,
    dashboard_html: Optional[str] = None,
    deadline: Optional[float] = None,
) -> List[Dict[str, Any]]:
    pages = [
        f"{base_url}/my/",
        f"{base_url}/my/courses.php",
    ]
    if not only_current_term:
        pages.extend(
            [
                f"{base_url}/course/index.php?mycourses=1",
                f"{base_url}/my/courses.php?classification=all",
                f"{base_url}/my/courses.php?classification=past",
                f"{base_url}/my/courses.php?classification=hidden",
                f"{base_url}/grade/report/overview/index.php",
                f"{base_url}/calendar/view.php?view=month",
                f"{base_url}/calendar/export.php",
            ]
        )
        if dashboard_html is not None:
            pages = [url for url in pages if '/course/index.php' not in url and '/calendar/' not in url]
    found: Dict[int, Dict[str, Any]] = {}
    current_key = current_semester_key()
    sesskey: Optional[str] = None
    timeline_scanned = False
    for index, url in enumerate(pages):
        remaining = deadline - time.monotonic() if deadline is not None else timeout
        if remaining <= 0:
            break
        try:
            html = dashboard_html if index == 0 and dashboard_html is not None else safe_request(
                sess, "GET", url, headers=HEADERS, timeout=min(timeout, remaining),
            ).text
            if not sesskey:
                sesskey = _extract_moodle_sesskey(html)
            if dashboard_html is not None and sesskey and not only_current_term and not timeline_scanned:
                timeline_scanned = True
                for course in _gather_timeline_courses(sess, base_url, sesskey, timeout=timeout, deadline=deadline):
                    found[course["id"]] = course
            for course in _gather_embedded_courses(html, base_url, allow_unmarked=False):
                course_title = str(course.get("title") or "")
                semester = parse_course_semester(course_title)
                if only_current_term and semester["key"] != current_key:
                    continue
                _merge_course(
                    found,
                    course_id=course.get("id"),
                    title=course_title,
                    url=course.get("url"),
                    base_url=base_url,
                )
            soup = BeautifulSoup(html, "html.parser")
            for a_tag in soup.find_all("a", href=True):
                match = COURSE_LINK_RE.search(a_tag["href"])
                if not match:
                    continue
                cid = int(match.group(1))
                title = extract_text(a_tag)
                semester = parse_course_semester(title)
                if only_current_term and semester["key"] != current_key:
                    continue
                _merge_course(
                    found,
                    course_id=cid,
                    title=title,
                    url=a_tag["href"],
                    base_url=base_url,
                )
        except Exception:
            continue
    if not only_current_term and sesskey and not timeline_scanned:
        try:
            for course in _gather_timeline_courses(sess, base_url, sesskey, timeout=timeout, deadline=deadline):
                _merge_course(
                    found,
                    course_id=course.get("id"),
                    title=course.get("title"),
                    url=course.get("url"),
                    base_url=base_url,
                )
        except Exception:
            pass
    courses = [found[idx] for idx in sorted(found.keys())]
    if only_current_term:
        for course in courses:
            semester = parse_course_semester(course.get("title"))
            course.update(semester_key=semester["key"], semester_label=semester["label"])
    return courses


def _course_sort_key(item: Dict[str, Any]):
    if not item.get("due_ts"):
        return (1, float("inf"))
    return (0, item["due_ts"])


def _global_sort_key(item: Dict[str, Any]):
    if not item.get("due_ts"):
        return (item.get("course_title", ""), 1, float("inf"))
    return (item.get("course_title", ""), 0, item["due_ts"])


def _save_debug_file(path: str, text: str, created_paths: Set[str]) -> None:
    try:
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(text)
        created_paths.add(path)
    except Exception:
        pass


def collect_assignments(options: CollectOptions) -> Dict[str, Any]:
    if options.moodle_token:
        from e3_tracker.assignments.services.moodle_api import collect_api_assignments
        return collect_api_assignments(options)
    sess = requests.Session()
    created_debug: Set[str] = set()

    configure_tls(sess, cafile=options.cafile, insecure=options.insecure)

    if options.debug:
        cleanup_debug_glob("debug_*.html")

    login_method = None
    if options.moodle_session:
        apply_cookie(sess, options.base_url, options.moodle_session)
        login_method = "cookie"
    elif options.username and options.password:
        api_identity = login_with_password(
            sess,
            options.base_url,
            options.username,
            options.password,
            timeout=options.timeout,
        )
        if isinstance(api_identity, dict) and api_identity.get("moodle_token"):
            from e3_tracker.assignments.services.moodle_api import collect_api_assignments
            return collect_api_assignments(replace(options, username=None, password=None,
                moodle_token=api_identity["moodle_token"], moodle_user_id=api_identity["moodle_user_id"]))
        login_method = "password"
    else:
        raise RuntimeError("請提供 MoodleSession 或帳密以登入 E3。")

    if options.all_courses or not options.course_id:
        only_current = not bool(options.all_courses_all_terms)
        courses = gather_my_courses(
            sess,
            options.base_url,
            timeout=options.timeout,
            only_current_term=only_current,
        )
        if not courses:
            raise RuntimeError("無法取得課程清單")
    else:
        courses = [
            {
                "id": options.course_id,
                "title": f"Course {options.course_id}",
                "url": f"{options.base_url}/course/view.php?id={options.course_id}",
            }
        ]

    available_semesters = _semester_catalog(courses)
    requested_semesters = normalize_semester_keys(options.semester_keys)
    if options.semester_keys is not None:
        selected_set = set(requested_semesters)
        selected_courses = [course for course in courses if course.get("semester_key") in selected_set]
        if not selected_courses and requested_semesters == [current_semester_key()]:
            fallback = next((item["key"] for item in available_semesters if item["key"] != "other"), None)
            if fallback:
                requested_semesters = [fallback]
                selected_set = {fallback}
                selected_courses = [course for course in courses if course.get("semester_key") in selected_set]
        courses = selected_courses
    else:
        requested_semesters = [item["key"] for item in available_semesters]

    per_course = []
    all_results: List[Dict[str, Any]] = []
    errors: List[Dict[str, Any]] = []

    for course in courses:
        cid = course["id"]
        ctitle = course.get("title", f"Course {cid}")
        list_url = f"{options.base_url}/local/courseextension/index.php?courseid={cid}&scope={options.scope}"
        assign_links: List[Any] = []
        list_error: Optional[Exception] = None
        try:
            resp = safe_request(
                sess,
                "GET",
                list_url,
                headers=HEADERS,
                timeout=options.timeout,
                allow_redirects=True,
            )
            if options.debug:
                _save_debug_file(f"debug_list_{cid}.html", resp.text, created_debug)
            if need_login_redirect(resp.text):
                raise RuntimeError("尚未登入或 Cookie 過期：請重新提供有效的 MoodleSession 或帳密。")
            assign_links = gather_assign_links_from_list_page(resp.text, options.base_url)
        except RuntimeError:
            raise
        except Exception as exc:
            list_error = exc

        if not assign_links:
            fallback_urls = [
                f"{options.base_url}/course/view.php?id={cid}",
                f"{options.base_url}/mod/assign/index.php?id={cid}",
            ]
            for idx, url in enumerate(fallback_urls):
                try:
                    resp = safe_request(
                        sess,
                        "GET",
                        url,
                        headers=HEADERS,
                        timeout=options.timeout,
                    )
                    if options.debug:
                        _save_debug_file(f"debug_fallback_{cid}_{idx+1}.html", resp.text, created_debug)
                    more = gather_assign_links_from_list_page(resp.text, options.base_url)
                    # When falling back, we need to merge results carefully
                    existing_urls = {link[1] for link in assign_links}
                    assign_links.extend([link for link in more if link[1] not in existing_urls])
                except RuntimeError:
                    raise
                except Exception:
                    pass

        if not assign_links and list_error is not None:
            response = getattr(list_error, "response", None)
            status_code = getattr(response, "status_code", None)
            # Removed/archived E3 courses commonly return 404 from the optional
            # courseextension page. The fallback pages have already been tried,
            # so this is an empty old course rather than a parsing failure.
            if status_code != 404:
                errors.append(
                    {"course_id": cid, "course_title": ctitle, "message": f"取得作業列表失敗：{list_error}"}
                )
        
        now = datetime.now(TAIPEI_TZ)
        course_results: List[Dict[str, Any]] = []
        for idx, (title, url, due_text_from_list, submitted_count, participant_count) in enumerate(
            assign_links, start=1
        ):
            try:
                resp = safe_request(
                    sess,
                    "GET",
                    url,
                    headers=HEADERS,
                    timeout=options.timeout,
                )
                if options.debug:
                    _save_debug_file(f"debug_assign_{cid}_{idx}.html", resp.text, created_debug)
                
                is_complete, is_incomplete, due_dt, raw_status, grade_text, submitted_dt, remaining_text, feedback_text, description = find_due_and_status_from_assign_page(resp.text, include_feedback=True, include_description=True, page_url=url)
                if not due_dt and due_text_from_list:
                    due_dt = parse_due_text_to_dt(due_text_from_list)

                if is_complete and not options.include_completed:
                    continue
                if (is_incomplete is None) or (not is_incomplete and not is_complete):
                    is_incomplete = True

                if is_incomplete or (is_complete and options.include_completed):
                    due_str = due_dt.astimezone(TAIPEI_TZ).strftime("%Y-%m-%d %H:%M") if due_dt else ""
                    overdue = bool(due_dt and due_dt < now)
                    due_ts = int(due_dt.timestamp()) if due_dt else None
                    submitted_ts = int(submitted_dt.timestamp()) if submitted_dt else None
                    item = {
                        "course_id": cid,
                        "course_title": ctitle,
                        "semester_key": course.get("semester_key", "other"),
                        "semester_label": course.get("semester_label", "其他課程"),
                        "title": title,
                        "url": url,
                        "due_at": due_str,
                        "due_ts": due_ts,
                        "submitted_at": submitted_dt.astimezone(TAIPEI_TZ).strftime("%Y-%m-%d %H:%M") if submitted_dt else None,
                        "submitted_ts": submitted_ts,
                        "remaining_text": remaining_text,
                        "overdue": overdue,
                        "completed": bool(is_complete),
                        "raw_status_text": raw_status,
                        "grade_text": grade_text,
                        "feedback_text": feedback_text,
                        "description": description,
                        "submitted_count": submitted_count,
                        "participant_count": participant_count,
                    }
                    course_results.append(item)
                    all_results.append(item)
            except RuntimeError:
                raise
            except Exception as exc:
                all_results.append(
                    {
                        "course_id": cid,
                        "course_title": ctitle,
                        "semester_key": course.get("semester_key", "other"),
                        "semester_label": course.get("semester_label", "其他課程"),
                        "title": title,
                        "url": url,
                        "due_at": "",
                        "due_ts": None,
                        "submitted_at": None,
                        "submitted_ts": None,
                        "remaining_text": None,
                        "overdue": False,
                        "completed": False,
                        "raw_status_text": f"解析失敗：{exc}",
                        "grade_text": None,
                        "feedback_text": None,
                        "submitted_count": None,
                        "participant_count": None,
                    }
                )
                errors.append(
                    {
                        "course_id": cid,
                        "course_title": ctitle,
                        "assignment_title": title,
                        "message": f"解析失敗：{exc}",
                    }
                )

        course_results.sort(key=_course_sort_key)
        per_course.append(
            {
                "id": cid,
                "title": ctitle,
                "url": course.get("url"),
                "semester_key": course.get("semester_key", "other"),
                "semester_label": course.get("semester_label", "其他課程"),
                "assignments": course_results,
                "detected_assign_links": len(assign_links),
            }
        )

    all_results.sort(key=_global_sort_key)

    return {
        "courses": per_course,
        "all_assignments": all_results,
        "debug_files": created_debug,
        "errors": errors,
        "login_method": login_method,
        "available_semesters": available_semesters,
        "selected_semesters": requested_semesters,
    }


def merge_current_semester_cache(
    previous_result: Optional[Dict[str, Any]],
    refreshed_result: Optional[Dict[str, Any]],
    *,
    selected_keys: Optional[Sequence[str]] = None,
    now: Optional[datetime] = None,
) -> Dict[str, Any]:
    previous = deepcopy(previous_result) if isinstance(previous_result, dict) else {}
    refreshed = deepcopy(refreshed_result) if isinstance(refreshed_result, dict) else {}
    annotate_result_semesters(previous)
    annotate_result_semesters(refreshed)
    current_key = current_semester_key(now)

    merged_by_id: Dict[int, Dict[str, Any]] = {}
    for course in previous.get("courses") or []:
        if not isinstance(course, dict) or course.get("semester_key") == current_key:
            continue
        try:
            course_id = int(course.get("id"))
        except (TypeError, ValueError):
            continue
        merged_by_id[course_id] = course

    for course in refreshed.get("courses") or []:
        if not isinstance(course, dict):
            continue
        try:
            course_id = int(course.get("id"))
        except (TypeError, ValueError):
            continue
        semester = _course_semester(course, now)
        course["semester_key"] = semester["key"]
        course["semester_label"] = semester["label"]
        merged_by_id[course_id] = course

    def course_order(course: Dict[str, Any]) -> Any:
        semester = parse_course_semester(course.get("title"), now)
        year, term = semester["sort_key"]
        return (-year, -term, str(course.get("title") or ""))

    courses = sorted(merged_by_id.values(), key=course_order)
    all_assignments: List[Dict[str, Any]] = []
    for course in courses:
        semester_key = str(course.get("semester_key") or "other")
        semester_label = str(course.get("semester_label") or "其他課程")
        course_id = course.get("id")
        course_title = str(course.get("title") or f"Course {course_id}")
        assignments = [item for item in (course.get("assignments") or []) if isinstance(item, dict)]
        for item in assignments:
            item["course_id"] = course_id
            item["course_title"] = course_title
            item["semester_key"] = semester_key
            item["semester_label"] = semester_label
        assignments.sort(key=_course_sort_key)
        course["assignments"] = assignments
        all_assignments.extend(assignments)
    all_assignments.sort(key=_global_sort_key)

    catalog = _semester_catalog(courses, now)
    available_keys = {item["key"] for item in catalog}
    selected = normalize_semester_selection(selected_keys)
    if not selected:
        selected = normalize_semester_selection(previous.get("selected_semesters"))
    selected = [key for key in selected if key in available_keys]
    if not selected:
        selected = [current_key] if current_key in available_keys else [item["key"] for item in catalog[:1]]

    result = dict(refreshed)
    result["courses"] = courses
    result["all_assignments"] = all_assignments
    result["available_semesters"] = catalog
    result["selected_semesters"] = selected
    return result
