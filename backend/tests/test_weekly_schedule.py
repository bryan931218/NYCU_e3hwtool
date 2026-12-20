import unittest
from unittest.mock import patch

from e3_tracker.assignments.services import weekly_schedule as weekly

BASE = "https://e3p.nycu.edu.tw"
COURSE = {"id": 12, "title": "1151.535650.視訊壓縮", "semester_key": "115-1"}


class WeeklyTests(unittest.TestCase):
    def test_days_consecutive_periods_separate_rooms_and_gaps(self):
        self.assertEqual(weekly.parse_class_times("M56R2-EC122[GF]"), [
            {"day": 1, "start": "13:20", "end": "15:10", "room": "EC122[GF]"},
            {"day": 4, "start": "09:00", "end": "09:50", "room": "EC122[GF]"},
        ])
        rows = weekly.parse_class_times("T13-ED101[GF],Wn-教室,FaBc,S9,Uyz")
        self.assertEqual([(s["day"], s["start"], s["end"]) for s in rows], [
            (0, "06:00", "07:50"), (2, "08:00", "08:50"), (2, "10:10", "11:00"),
            (3, "12:20", "13:10"), (5, "18:30", "21:20"), (6, "17:30", "18:20")])

    def test_unconfirmed_or_conflicting_times_are_not_guessed(self):
        for raw in ("M23-A,M2-B", "M56-單週", "每週一 3:20-4:20pm", "待訂", "", None, "R0", "F1,???"):
            self.assertEqual(weekly.parse_class_times(raw), [], raw)

    def test_code_must_match_semester_and_data_must_match_request(self):
        identity = ("115", "1", "535650")
        self.assertEqual(weekly.public_course_key(BASE, COURSE), identity)
        self.assertEqual(weekly.public_course_key(BASE, dict(COURSE, title="【115上學期】535650視訊壓縮")), identity)
        self.assertIsNone(weekly.public_course_key(BASE, dict(COURSE, semester_key="114-2")))
        self.assertIsNone(weekly.public_course_key("https://example.com", COURSE))
        data = dict(acy="115", semester="2", cos_id="535650", cos_time="W12")
        with patch.object(weekly, "public_course_data", return_value=(data, "")) as lookup:
            with self.assertRaises(ValueError):
                weekly.read_times(identity)
            self.assertEqual(lookup.call_args.args[:4], (*identity, "getCrsOutlineBase"))

    def test_requests_coalesce_without_reusing_private_course_ids(self):
        cache = weekly.WeeklySchedule()
        self.addCleanup(cache.pool.shutdown)
        with patch.object(cache.pool, "submit") as submit:
            self.assertTrue(cache.snapshot(BASE, [COURSE])["pending"])
            cache.snapshot(BASE, [COURSE])
            submit.assert_called_once()
            lookup, key = submit.call_args.args
            with patch.object(weekly, "read_times", return_value=weekly.parse_class_times("R2")):
                lookup(key)
            result = cache.snapshot(BASE, [dict(COURSE, id=699)])
            self.assertEqual(list(result["meetings"]), ["699"])
            self.assertFalse(result["pending"])
            submit.assert_called_once()
