"""Non-blocking weekly class times from NYCU's public timetable."""
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
import re
import threading
import time
import unicodedata

import requests

from .course_insight_outline import public_course_data, public_course_key


# https://coz.aa.nycu.edu.tw/classroom (Taipei, Monday through Sunday)
DAYS = "UMTWRFS"
PERIODS = "YZ1234N56789ABCD"
START = ("06:00", "07:00", "08:00", "09:00", "10:10", "11:10", "12:20", "13:20",
         "14:20", "15:30", "16:30", "17:30", "18:30", "19:30", "20:30", "21:30")
END = ("06:50", "07:50", "08:50", "09:50", "11:00", "12:00", "13:10", "14:10",
       "15:10", "16:20", "17:20", "18:20", "19:20", "20:20", "21:20", "22:20")
BLOCK = re.compile(r"([UMTWRFS])([YZ1234N56789ABCD]+)", re.I)
PART = re.compile(r"((?:[UMTWRFS][YZ1234N56789ABCD]+)+)(?:\s*-\s*([^,;、/\n]{0,40}))?", re.I)


def parse_class_times(value):
    """M56R2-EC122[GF] means two separate meetings, not an interval spanning days."""
    if not isinstance(value, str) or len(value) > 500:
        return []
    text = unicodedata.normalize("NFKC", value).strip()
    meetings = {}
    for segment in re.split(r"[,;、/\n]+|(?<=\])\s+(?=[UMTWRFS][YZ1234N56789ABCD])", text, flags=re.I):
        if not segment.strip():
            continue
        part = PART.fullmatch(segment.strip())
        if not part:
            return []
        room = (part[2] or "").strip()
        if re.search(r"[<>]|(?:單週|雙週|隔週)|\s[MTWRFSU][1-9]", room, re.I):
            return []
        for day, periods in BLOCK.findall(part[1].upper()):
            for period in periods:
                key = (DAYS.index(day), PERIODS.index(period))
                if key in meetings and meetings[key] != room:
                    return []
                meetings[key] = room
    rows = []
    previous = None
    for (day, index), room in sorted(meetings.items()):
        if previous == (day, index - 1, room):
            rows[-1]["end"] = END[index]
        else:
            rows.append({"day": day, "start": START[index], "end": END[index], "room": room})
        previous = (day, index, room)
    return rows


def read_times(identity):
    data, _ = public_course_data(*identity, "getCrsOutlineBase", time.monotonic() + 8)
    if tuple(str(data.get(k)) for k in ("acy", "semester", "cos_id")) != identity or "cos_time" not in data:
        raise ValueError("Mismatched course timetable")
    # crs_meeting_time in the description refers to office hours, not class.
    return parse_class_times(data["cos_time"])


class WeeklySchedule:
    """Only cache public course codes and times. Never queue user details or E3 credentials."""

    def __init__(self):
        self.pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="nycu-weekly")
        self.lock = threading.Lock()
        self.pending = set()
        self.cache = OrderedDict()

    def _load(self, identity):
        rows, ttl = None, 60
        try:
            rows = read_times(identity)
            ttl = 6 * 3600 if rows else 1800
        except (requests.RequestException, ValueError, TimeoutError):
            pass
        finally:
            with self.lock:
                self.pending.discard(identity)
                self.cache[identity] = (time.monotonic() + ttl, rows)
                self.cache.move_to_end(identity)
                if len(self.cache) > 2048:
                    self.cache.popitem(last=False)

    def snapshot(self, base, courses):
        found, pending, unavailable = {}, False, 0
        now = time.monotonic()
        with self.lock:
            for course in courses:
                identity = public_course_key(base, course)
                if not identity:
                    unavailable += 1
                    continue
                until, rows = self.cache.get(identity, (0, None))
                if until <= now:
                    pending = True
                    if identity not in self.pending and len(self.pending) < 60:
                        self.pending.add(identity)
                        self.pool.submit(self._load, identity)
                elif rows:
                    found[str(course["id"])] = rows
                else:
                    unavailable += 1
        return {"meetings": found, "pending": pending, "unavailable": unavailable}
