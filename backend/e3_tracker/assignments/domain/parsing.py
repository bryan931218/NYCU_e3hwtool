import re
import unicodedata
from datetime import datetime
from typing import List, Optional, Sequence, Set, Tuple

from bs4 import BeautifulSoup
from dateutil import parser as dtparser

from e3_tracker.platform.constants import ASSIGN_LINK_RE, COMPLETED_KEYWORDS, DUE_LABELS, GRADE_LABELS, INCOMPLETE_KEYWORDS, TAIPEI_TZ


def extract_text(el) -> str:
    return re.sub(r"\s+", " ", el.get_text(strip=True)) if el else ""


def assignment_description(html, page_url):
    """Read the teacher's introduction only; never include submission or grading tables."""
    from .course_announcements import safe_message_content
    soup = html if isinstance(html, BeautifulSoup) else BeautifulSoup(html, 'html.parser')
    intro = soup.select_one('#intro, [data-region="intro"], .assignment-intro, [data-region="activity-description"], .activity-description')
    if intro is None:
        return {'content': '', 'links': [], 'unavailable': True}
    attachments = soup.select('.activityattachments a[href]')
    for block in intro.select('.activityattachments'):
        block.extract()
    return safe_message_content(intro, page_url, attachments, bullets=True)


def _is_placeholder_title(title: str) -> bool:
    if not title:
        return True
    normalized = title.strip().lower()
    if len(normalized) <= 2:
        return True
    compact = re.sub(r"[\s\[\]]+", "", normalized)
    return compact in {"view", "檢視", "查看", "assignment", "作業"}


def _normalize_label(text: str) -> str:
    return re.sub(r"\s+", " ", text or "").strip().strip(":：").lower()


def _matches_labeled_field(label: str, candidates: Sequence[str]) -> bool:
    normalized = _normalize_label(label)
    return any(
        normalized == candidate or normalized.startswith(f"{candidate}:") or normalized.startswith(f"{candidate} ")
        for candidate in candidates
    )


def _clean_grade_text(value: Optional[str]) -> Optional[str]:
    text = re.sub(r"\s+", " ", value or "").strip()
    if not text or text in {"-", "—", "N/A"}:
        return None
    return text


def feedback_element(soup):
    labels = {"feedback comments", "feedback comment", "評語", "回饋評語", "回饋意見", "教師評語", "老師評語", "評分回饋"}
    for label_node in soup.select("tr > th, tr > td:first-child, dt"):
        if _normalize_label(extract_text(label_node)) not in labels:
            continue
        content = label_node.find_next_sibling("dd" if label_node.name == "dt" else "td")
        if content is None:
            continue
        text = re.sub(r"\s+", " ", content.get_text(" ", strip=True)).strip()
        if text.casefold() not in {"", "-", "—", "n/a", "no feedback", "尚無評語", "無評語"}:
            return content
    return None


def _find_feedback_text(soup):
    content = feedback_element(soup)
    if content is not None:
        return re.sub(r"\s+", " ", content.get_text(" ", strip=True)).strip()[:4000]
    return None


def find_due_and_status_from_assign_page(
    html: str, *, include_feedback: bool = False, include_description: bool = False,
    page_url: str = 'https://e3p.nycu.edu.tw/mod/assign/view.php',
) -> tuple:
    soup = BeautifulSoup(html, "html.parser")
    status_cell_text = ""
    due_str = None
    grade_text = None
    submitted_str = None
    remaining_text = None
    submission_labels = [
        "submission time",
        "submitted on",
        "last submission",
        "last modified",
        "繳交時間",
        "提交時間",
        "最後修改",
        "最後繳交",
        "最後提交",
    ]

    for tr in soup.find_all("tr"):
        th = tr.find(["th", "td"])
        tds = tr.find_all("td")
        label = extract_text(th) if th else ""
        label_lower = label.lower()
        if any(lbl in label_lower for lbl in ["submission status", "繳交狀態", "提交狀態"]):
            status_cell_text = extract_text(tds[-1]) if tds else extract_text(tr)
        if any(lbl.lower() in label_lower for lbl in [s.lower() for s in DUE_LABELS]):
            if tds:
                due_str = extract_text(tds[-1])
        if _matches_labeled_field(label, GRADE_LABELS):
            grade_text = _clean_grade_text(extract_text(tds[-1]) if tds else extract_text(tr))
        if not submitted_str and any(lbl in label_lower for lbl in submission_labels):
            submitted_str = extract_text(tds[-1]) if tds else extract_text(tr)
        if not remaining_text and any(lbl in label_lower for lbl in ["剩餘時間", "time remaining"]):
            remaining_text = extract_text(tds[-1]) if tds else extract_text(tr)

    for dt in soup.find_all("dt"):
        label = extract_text(dt)
        label_lower = label.lower()
        if not status_cell_text and any(lbl in label_lower for lbl in ["submission status", "繳交狀態", "提交狀態"]):
            status_cell_text = extract_text(dt.find_next_sibling("dd"))
        if not due_str and any(lbl.lower() in label_lower for lbl in [s.lower() for s in DUE_LABELS]):
            due_str = extract_text(dt.find_next_sibling("dd"))
        if grade_text is None and _matches_labeled_field(label, GRADE_LABELS):
            grade_text = _clean_grade_text(extract_text(dt.find_next_sibling("dd")))
        if not submitted_str and any(lbl in label_lower for lbl in submission_labels):
            submitted_str = extract_text(dt.find_next_sibling("dd"))
        if not remaining_text and any(lbl in label_lower for lbl in ["剩餘時間", "time remaining"]):
            remaining_text = extract_text(dt.find_next_sibling("dd"))

    if not due_str:
        block_text = extract_text(soup)
        for label in DUE_LABELS:
            if label.lower() in block_text.lower():
                match = re.search(r"(\d{4}[/-]\d{1,2}[/-]\d{1,2}(\s+\d{1,2}:\d{2}(:\d{2})?)?)", block_text)
                if match:
                    due_str = match.group(1)
                    break
    else:
        block_text = extract_text(soup)

    if not remaining_text:
        remaining_match = re.search(
            r"((?:提早|提前|逾期)\s*\d+\s*[日天](?:\s*\d+\s*小時)?(?:\s*\d+\s*分鐘)?(?:\s*就)?繳交作業)",
            block_text,
        )
        if not remaining_match:
            remaining_match = re.search(
                r"((?:提早|提前|逾期|準時)(?:\s*\d+\s*[日天])?(?:\s*\d+\s*小時)?(?:\s*\d+\s*分鐘)?(?:\s*就)?繳交作業)",
                block_text,
            )
        if remaining_match:
            remaining_text = remaining_match.group(1)

    low = status_cell_text.lower()
    status_is_complete = any(kw in low for kw in [s.lower() for s in COMPLETED_KEYWORDS])
    status_is_incomplete = any(kw in low for kw in [s.lower() for s in INCOMPLETE_KEYWORDS])
    if status_is_complete and status_is_incomplete:
        status_is_complete = False

    due_dt = None
    if due_str:
        try:
            due_dt = dtparser.parse(due_str, dayfirst=False, fuzzy=True)
            if due_dt.tzinfo is None:
                due_dt = TAIPEI_TZ.localize(due_dt)
            else:
                due_dt = due_dt.astimezone(TAIPEI_TZ)
        except Exception:
            due_dt = None

    submitted_dt = None
    if submitted_str:
        try:
            submitted_dt = dtparser.parse(submitted_str, dayfirst=False, fuzzy=True)
            if submitted_dt.tzinfo is None:
                submitted_dt = TAIPEI_TZ.localize(submitted_dt)
            else:
                submitted_dt = submitted_dt.astimezone(TAIPEI_TZ)
        except Exception:
            submitted_dt = None

    result = (status_is_complete, status_is_incomplete, due_dt, status_cell_text.strip(), grade_text, submitted_dt, remaining_text)
    if include_feedback:
        result = (*result, _find_feedback_text(soup))
    if include_description:
        result = (*result, assignment_description(soup, page_url))
    return result


def parse_due_text_to_dt(due_text: Optional[str]):
    if not due_text:
        return None
    try:
        value = dtparser.parse(due_text, dayfirst=False, fuzzy=True)
        if value.tzinfo is None:
            return TAIPEI_TZ.localize(value)
        return value.astimezone(TAIPEI_TZ)
    except Exception:
        return None


def _submission_counts(cell) -> Tuple[Optional[int], Optional[int]]:
    # E3 local/courseextension translates both the header and count labels.
    text = unicodedata.normalize("NFKC", cell.get_text(" ", strip=True))
    number = r"(?<![\d,])(\d{1,3}(?:,\d{3})+|\d+)(?![\d,])\s*(?:(?:個|人)\s*)?"
    submitted = re.search(number + r"(?:已繳(?:交)?|submitted\b)", text, re.I)
    unsubmitted = re.search(number + r"(?:未繳(?:交)?|not\s+submitted\b|unsubmitted\b)", text, re.I)
    if not submitted or not unsubmitted:
        return None, None
    submitted_count = int(submitted.group(1).replace(",", ""))
    return submitted_count, submitted_count + int(unsubmitted.group(1).replace(",", ""))


def gather_assign_links_from_list_page(
    html: str, base_url: str
) -> List[Tuple[str, str, Optional[str], Optional[int], Optional[int]]]:
    soup = BeautifulSoup(html, "html.parser")
    links: List[Tuple[str, str, Optional[str], Optional[int], Optional[int]]] = []
    date_pattern = re.compile(r"\d{4}[/-]\d{1,2}[/-]\d{1,2}(?:\s+\d{1,2}:\d{2}(?::\d{2})?)?")

    for table in soup.find_all("table"):
        headers: Sequence[str] = []
        header_row = table.find("tr")
        if header_row:
            headers = [extract_text(th).strip() for th in header_row.find_all(["th", "td"])]
        
        due_col_idx = -1
        status_col_idx = -1
        for idx, header in enumerate(headers):
            if any(lbl in header for lbl in DUE_LABELS) or any(lbl.lower() in header.lower() for lbl in DUE_LABELS):
                due_col_idx = idx
            if "繳交狀態" in header or "submission status" in header.lower() or _normalize_label(header) == "status":
                status_col_idx = idx

        for tr in table.find_all("tr"):
            cells = tr.find_all(["td", "th"])
            candidates = tr.find_all("a", href=True)
            target = None
            for a_tag in candidates:
                if ASSIGN_LINK_RE.search(a_tag["href"]):
                    target = a_tag
                    break
            if not target:
                continue
            href = target["href"]
            url = href if href.startswith("http") else base_url.rstrip("/") + "/" + href.lstrip("/")
            title = extract_text(target)
            if _is_placeholder_title(title):
                alt_title = target.get("data-activityname") or target.get("aria-label") or target.get("title")
                if alt_title:
                    title = extract_text(BeautifulSoup(str(alt_title), "html.parser"))
            
            if _is_placeholder_title(title) and cells:
                guessed = extract_text(cells[0])
                if guessed:
                    title = guessed
            
            due_text = None
            if due_col_idx != -1 and len(cells) > due_col_idx:
                due_text = extract_text(cells[due_col_idx])
            if not due_text:
                row_text = extract_text(tr)
                match = date_pattern.search(row_text)
                if match:
                    due_text = match.group(0)

            submitted_count, participant_count = None, None
            if status_col_idx != -1 and len(cells) > status_col_idx:
                submitted_count, participant_count = _submission_counts(cells[status_col_idx])

            links.append((title, url, due_text, submitted_count, participant_count))

    if not links:
        # Fallback for when there's no table structure
        for a_tag in soup.find_all("a", href=True):
            href = a_tag["href"]
            if ASSIGN_LINK_RE.search(href):
                url = href if href.startswith("http") else base_url.rstrip("/") + "/" + href.lstrip("/")
                title = extract_text(a_tag)
                if _is_placeholder_title(title):
                    alt_title = a_tag.get("data-activityname") or a_tag.get("aria-label") or a_tag.get("title")
                    if alt_title:
                        title = extract_text(BeautifulSoup(str(alt_title), "html.parser"))
                if _is_placeholder_title(title):
                    tr_parent = a_tag.find_parent("tr")
                    if tr_parent:
                        tds = tr_parent.find_all(["td", "th"])
                        if tds:
                            guessed = extract_text(tds[0])
                            if guessed:
                                title = guessed
                links.append((title, url, None, None, None))

    uniq = []
    seen: Set[str] = set()
    for title, url, due_text, s_count, p_count in links:
        if url not in seen:
            uniq.append((title, url, due_text, s_count, p_count))
            seen.add(url)
    return uniq
