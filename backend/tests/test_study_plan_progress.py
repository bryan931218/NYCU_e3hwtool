import json
import math
import os
import re
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from threading import Barrier, Event
from unittest.mock import patch

from e3_tracker.platform.application import create_app
from e3_tracker.bootstrap import _build_schedule, _calibrate_history_through_today
from e3_tracker.bootstrap import create_app as create_study_app
from e3_tracker.study.application import _daily_display_completion, _study_plan_today_progress_days, _study_plan_schedule_definitions
from e3_tracker.study.domain.study_rest_day_runtime import redistribute_rest_day_allocations
from e3_tracker.study.services.study_progress import _study_plan_pace_history, _study_plan_progress_race, _study_plan_progress_summary, _study_plan_progress_week, _study_plan_range_credited_seconds, _study_plan_interleave_video_queues, _study_plan_subject_status, _study_plan_task_video_queue, _study_plan_credited_video_seconds, _study_plan_video_completion, _study_plan_business_date
from e3_tracker.study.domain.study_plan_data import STUDY_PLAN_VIDEO_INVENTORY
from e3_tracker.study.domain.november_plan_checkpoint import (
    BASELINE_BY_SUBJECT, PLAN_END, PLAN_START, SUBJECT_TARGETS,
)


class StudyPlanProgressTests(unittest.TestCase):
    def test_concurrent_progress_pages_share_a_cold_history_read(self):
        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {
            "E3_CACHE_DIR": folder,
            "E3_DATABASE_URL": "",
            "DATABASE_URL": "",
            "E3_SESSION_COOKIE_SECURE": "0",
        }):
            app = create_study_app()
            storage = app.extensions["e3_storage"]
            concurrent_requests = Barrier(2)

            @app.before_request
            def coordinate_requests():
                concurrent_requests.wait(timeout=5)

            def read_slow_history(**_):
                Event().wait(0.2)
                return []

            def load_progress():
                return app.test_client().get("/study-progress").status_code

            try:
                with (
                    patch.object(storage, "list_study_plan_activity_events", side_effect=read_slow_history) as history,
                    ThreadPoolExecutor(max_workers=2) as clients,
                ):
                    self.assertEqual(list(clients.map(lambda _: load_progress(), range(2))), [200, 200])
                    history.assert_called_once()
            finally:
                storage._engine.dispose()

    def test_daily_percent_does_not_round_incomplete_to_100(self):
        self.assertEqual(_daily_display_completion(99.99), 99.9)
        self.assertEqual(_daily_display_completion(100), 100)

    def test_restored_plan_matches_subject_bars_daily_badges_and_race(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.dict(os.environ, {
                "E3_CACHE_DIR": temp_dir,
                "E3_DATABASE_URL": "",
                "E3_SESSION_COOKIE_SECURE": "0",
            }):
                app = create_study_app()
            storage = app.extensions["e3_storage"]
            try:
                settings = dict(
                    start_date=PLAN_START, end_date=PLAN_END,
                    weekday_minutes=240, weekend_minutes=240,
                    baseline_by_subject=BASELINE_BY_SUBJECT,
                    subject_targets=SUBJECT_TARGETS,
                )
                storage.save_study_plan_replan_settings(**settings)
                allocations_by_day = {
                    day["date"].isoformat(): day["allocations"]
                    for week in _build_schedule(STUDY_PLAN_VIDEO_INVENTORY, settings)
                    for day in week["daily_targets"]
                }
                remaining_days = {
                    day: amounts for day, amounts in allocations_by_day.items()
                    if day >= PLAN_START and amounts
                }
                self.assertEqual(
                    list(remaining_days), [f"2026-11-{day}" for day in range(20, 31)]
                )
                for amounts in remaining_days.values():
                    self.assertEqual(set(amounts), {"作業系統", "演算法"})
                    self.assertAlmostEqual(sum(amounts.values()), sum(SUBJECT_TARGETS.values()) / 11)
                for subject, total in SUBJECT_TARGETS.items():
                    self.assertAlmostEqual(
                        sum(amounts[subject] for amounts in remaining_days.values()), total
                    )
                targets = {day: sum(amounts.values()) for day, amounts in allocations_by_day.items()}
                nov19_target = targets["2026-11-19"]
                nov20_target = targets["2026-11-20"]
                from tests.security_helpers import csrf_client
                client = csrf_client(app)
                token = "checkpoint-card-test-session"
                storage.save_web_session(token, "test-admin", is_admin=True)
                with client.session_transaction() as session:
                    session.update(username="test-admin", session_token=token, is_admin=True)
                inventory = storage.list_study_plan_videos_with_records()

                def load_page(today, nov19_seconds, replan_progress=None):
                    events = [
                        {"day": "2026-11-19", "subject": "計算機組織",
                         "delta_seconds": nov19_seconds, "watched_seconds": nov19_seconds,
                         "duration_seconds": 30000, "sequence": 1, "video_id": 0},
                    ]
                    pending_seconds = dict(BASELINE_BY_SUBJECT)
                    for subject, seconds in (replan_progress or {}).items():
                        pending_seconds[subject] += seconds
                    records = []
                    for video in sorted(inventory, key=lambda item: item["sequence"]):
                        subject = video["subject"]
                        amount = min(video["duration_seconds"], max(0, pending_seconds[subject]))
                        pending_seconds[subject] -= amount
                        records.append(dict(video, watched_seconds=amount))

                    def activity(*, start_day=None, end_day=None, day=None):
                        return [
                            event for event in events
                            if (day or start_day or "") <= event["day"] <= (day or end_day or "9999")
                        ]
                    with (
                        patch("e3_tracker.study.application._study_plan_business_date", return_value=today),
                        patch.object(storage, "list_study_plan_activity_events", side_effect=activity),
                        patch.object(storage, "list_study_plan_videos_with_records", return_value=records),
                        patch("e3_tracker.study.application.time", wraps=time) as app_time,
                    ):
                        app_time.monotonic.return_value = load_page.clock
                        load_page.clock += 30
                        response = client.get("/study-progress")
                        admin = client.get("/admin/study-plan")
                    self.assertEqual(response.status_code, 200)
                    self.assertEqual(admin.status_code, 200)
                    html = response.get_data(as_text=True)
                    cards = {
                        re.search(r'class="day-date">([^<]+)', card)[1]: card
                        for card in re.findall(r'<article class="day-chip.*?</article>', html, re.S)
                    }
                    return html, cards, admin.get_data(as_text=True)

                load_page.clock = 100
                html, cards, _ = load_page(date(2026, 11, 19), 8275)
                self.assertIn("完成度</span><strong>100.0%", cards["11/18"])
                self.assertIn(f"完成度</span><strong>{8275 / nov19_target * 100:.1f}%", cards["11/19"])
                self.assertIn(f'class="pace-number">{(nov19_target - 8275) / 3600:.1f}', html)

                nov20_allocations = allocations_by_day["2026-11-20"]
                os_target = nov20_allocations["作業系統"]
                algo_target = nov20_allocations["演算法"]
                html, cards, _ = load_page(
                    date(2026, 11, 20), 18276,
                    {"作業系統": os_target - 600, "演算法": algo_target + 400},
                )
                self.assertIn("完成度</span><strong>100.0%", cards["11/19"])
                self.assertIn('class="day-hours">2.52h', cards["11/20"])
                self.assertIn('class="day-focus">OS 1.88h＋演算法 0.64h', cards["11/20"])
                self.assertIn(f"完成度</span><strong>{(nov20_target - 600) / nov20_target * 100:.1f}%", cards["11/20"])
                self.assertIn('class="day-chip early"', cards["11/21"])
                self.assertIn('class="pace-number">0.2', html)
                self.assertIn('class="pace-unit">小時待補', html)

                # Reproduce the submitted screenshot: both courses covered today
                # plus part of tomorrow's allocation, without extra watch events.
                os_ahead, algo_ahead = 140, 1396
                html, cards, admin = load_page(
                    date(2026, 11, 20), 18276,
                    {"作業系統": os_target + os_ahead, "演算法": algo_target + algo_ahead},
                )
                self.assertIn('class="day-chip complete"', cards["11/20"])
                self.assertIn("完成度</span><strong>100.0%", cards["11/20"])
                self.assertIn('class="day-chip early"', cards["11/21"])
                self.assertIn(f"完成度</span><strong>{(os_ahead + algo_ahead) / nov20_target * 100:.1f}%", cards["11/21"])
                self.assertIn('class="day-chip upcoming"', cards["11/22"])
                self.assertIn('class="pace-unit">小時領先', html)
                self.assertIn('class="pace-number">0.4', html)
                self.assertIn('目前差距</span><strong>+0.4h', html)
                focus_cards = re.findall(
                    r'<div class="day-chip (\w+)" data-focus-day-date="[^"]+".*?(?=<div class="day-chip|</section>)',
                    admin, re.S,
                )
                self.assertEqual(focus_cards[-3:], ["complete", "early", "upcoming"])

                # On Tuesday the focus week and timeline must use the same
                # dates, even with a shortfall left at the previous Sunday.
                os_advance = os_target * 5
                for missing_seconds in (12, 25):
                    with self.subTest(missing_seconds=missing_seconds):
                        progress = {"作業系統": os_advance, "演算法": algo_target * 3 - missing_seconds}
                        _, cards, admin = load_page(date(2026, 11, 24), 18276, progress)
                        self.assertIn('data-current-week-start="2026-11-23"', admin)
                        self.assertIn('data-focus-day-date="2026-11-24"', admin)
                        self.assertNotIn('data-focus-day-date="2026-11-22"', admin)
                        self.assertIn("11/24", cards)
                        previous_row = admin.split('data-timeline-week-start="2026-11-16"', 1)[1].split(
                            'data-timeline-week-start="2026-11-23"', 1
                        )[0]
                        if missing_seconds == 12:
                            self.assertIn("已達標", previous_row)
                            self.assertIn("data-week-completion>100.0%", previous_row)
                        else:
                            self.assertIn("待補", previous_row)
                            self.assertIn("data-week-completion>99.9%", previous_row)
                            self.assertIn("data-week-remaining>少於 1 分鐘", previous_row)

                with patch("e3_tracker.study.application._study_plan_business_date", return_value=date(2026, 11, 24)):
                    panels_response = client.get("/admin/study-plan?view=week-panels&subject=作業系統")
                    first_video = inventory[0]
                    progress_response = client.post(
                        "/admin/study-plan/video-progress",
                        json={
                            "video_id": first_video["id"],
                            "watched_seconds": 10,
                            "expected_version": first_video["progress_version"],
                        },
                    )
                panels_html = panels_response.get_data(as_text=True)
                self.assertEqual(panels_response.status_code, 200)
                self.assertIn('data-current-week-start="2026-11-23"', panels_html)
                self.assertIn('data-focus-day-date="2026-11-24"', panels_html)
                self.assertNotIn("<script", panels_html)
                self.assertEqual(progress_response.status_code, 200)
                synced_week = progress_response.get_json()["current_week"]
                self.assertEqual(synced_week["start"], "2026-11-23")
                self.assertEqual(synced_week["daily_recommendations"][1]["date"], "2026-11-24")
            finally:
                storage._engine.dispose()

    def test_history_calibration_marks_today_complete_without_fake_lead(self):
        weeks = [{
            "daily_targets": [
                {
                    "date": date(2026, 11, 19),
                    "allocations": {"作業系統": 1000.0, "演算法": 1000.0},
                },
                {
                    "date": date(2026, 11, 20),
                    "allocations": {"作業系統": 600.0},
                },
            ],
            "subject_targets": {"作業系統": 1600.0, "演算法": 1000.0},
            "subjects": ["作業系統", "演算法"],
        }]
        videos = [
            {"subject": "作業系統", "duration_seconds": 5000, "watched_seconds": 1200},
            {"subject": "演算法", "duration_seconds": 5000, "watched_seconds": 1000},
        ]
        settings = {
            "start_date": "2026-11-20",
            "baseline_by_subject": {"作業系統": 1200, "演算法": 1000},
        }

        calibrated = _calibrate_history_through_today(weeks, videos, settings)
        historical_target = sum(
            sum(day["allocations"].values())
            for week in calibrated
            for day in week["daily_targets"]
            if day["date"] <= date(2026, 11, 19)
        )
        self.assertEqual(historical_target, 2200)
        self.assertEqual(1200 + 1000 - historical_target, 0)
        self.assertEqual(
            calibrated[0]["daily_targets"][1]["allocations"],
            {"作業系統": 600.0},
        )

    def test_replan_does_not_rewrite_historical_rest_day_requirements(self):
        reference = _study_plan_schedule_definitions(STUDY_PLAN_VIDEO_INVENTORY)
        settings = {
            "start_date": "2026-11-20",
            "end_date": "2026-11-30",
            "weekday_minutes": 240,
            "weekend_minutes": 240,
            "baseline_by_subject": {},
            "subject_targets": {"作業系統": 72000, "演算法": 25200},
        }
        replanned = _study_plan_schedule_definitions(
            STUDY_PLAN_VIDEO_INVENTORY,
            settings,
        )
        historical = redistribute_rest_day_allocations(
            reference,
            ["2026-10-01"],
            reference_weeks=reference,
        )
        after_replan = redistribute_rest_day_allocations(
            replanned,
            ["2026-10-01"],
            reference_weeks=reference,
        )

        def day(weeks, key):
            return next(
                row
                for week in weeks
                for row in week["daily_targets"]
                if row["date"].isoformat() == key
            )

        self.assertEqual(
            after_replan_day := day(after_replan, "2026-11-16")["allocations"],
            day(historical, "2026-11-16")["allocations"],
        )
        self.assertTrue(after_replan_day)

    def test_daily_task_queue_includes_every_unfinished_video_needed(self):
        videos = [
            {"id": 1, "duration_seconds": 600, "watched_seconds": 600},
            {"id": 2, "duration_seconds": 600, "watched_seconds": 300},
            {"id": 3, "duration_seconds": 600, "watched_seconds": 0},
            {"id": 4, "duration_seconds": 600, "watched_seconds": 0},
        ]

        queue = _study_plan_task_video_queue(videos, 800)

        self.assertEqual([video["id"] for video in queue], [2, 3])
        self.assertNotIn(1, [video["id"] for video in queue])

    def test_daily_task_queues_alternate_subjects_before_repeating(self):
        discrete = [
            {"id": 1, "subject": "離散數學"},
            {"id": 2, "subject": "離散數學"},
            {"id": 3, "subject": "離散數學"},
        ]
        data_structures = [
            {"id": 4, "subject": "資料結構"},
            {"id": 5, "subject": "資料結構"},
        ]

        queue = _study_plan_interleave_video_queues([discrete, data_structures])

        self.assertEqual([video["id"] for video in queue], [1, 4, 2, 5, 3])
        self.assertEqual(
            [video["subject"] for video in queue[:2]],
            ["離散數學", "資料結構"],
        )

    def test_completed_video_credits_full_duration_despite_player_end_gap(self):
        self.assertEqual(_study_plan_credited_video_seconds(600, 596), 600)
        self.assertEqual(_study_plan_credited_video_seconds(600, 590), 590)

    def test_later_video_progress_does_not_fill_an_earlier_schedule_range(self):
        video_ranges = [
            (0, 100, {"duration_seconds": 100, "watched_seconds": 20}),
            (100, 200, {"duration_seconds": 100, "watched_seconds": 100}),
        ]

        self.assertEqual(_study_plan_range_credited_seconds(video_ranges, 0, 100), 20)
        self.assertEqual(_study_plan_range_credited_seconds(video_ranges, 100, 200), 100)

    def test_long_week_does_not_complete_with_minutes_remaining(self):
        week_rows = [
            {"number": 1, "target_seconds": 24 * 3600, "watched_seconds": 24 * 3600 - 180},
            {"number": 2, "target_seconds": 24 * 3600, "watched_seconds": 0},
        ]

        self.assertEqual(_study_plan_progress_week(week_rows)["number"], 1)

    def test_plan_page_applies_same_subject_progress_to_earliest_week_first(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.dict(
                os.environ,
                {
                    "E3_CACHE_DIR": temp_dir,
                    "E3_DATABASE_URL": "",
                    "E3_SESSION_COOKIE_SECURE": "0",
                },
            ):
                app = create_app()

            storage = app.extensions["e3_storage"]
            videos = storage.list_study_plan_videos_with_records()
            for video in videos:
                if video["subject"] != "線性代數":
                    continue
                storage.update_study_plan_video_progress(
                    video_id=int(video["id"]),
                    watched_seconds=float(video["duration_seconds"]),
                    expected_version=int(video["progress_version"]),
                )

            phase_week = next(
                definition
                for definition in _study_plan_schedule_definitions(videos)
                if set(definition["subjects"]) == {"離散數學", "資料結構"}
            )
            for subject, target_seconds in phase_week["subject_targets"].items():
                remaining = float(target_seconds)
                subject_videos = sorted(
                    (video for video in videos if video["subject"] == subject),
                    key=lambda video: int(video["sequence"]),
                    reverse=True,
                )
                for video in subject_videos:
                    if remaining <= 0:
                        break
                    storage.update_study_plan_video_progress(
                        video_id=int(video["id"]),
                        watched_seconds=float(video["duration_seconds"]),
                        expected_version=int(video["progress_version"]),
                    )
                    remaining -= float(video["duration_seconds"])

            token = "ordered-plan-test-session"
            storage.save_web_session(token, "test-admin", is_admin=True)
            from tests.security_helpers import csrf_client
            client = csrf_client(app)
            with client.session_transaction() as browser_session:
                browser_session["username"] = "test-admin"
                browser_session["session_token"] = token
                browser_session["is_admin"] = True

            response = client.get("/admin/study-plan")

            self.assertEqual(response.status_code, 200)
            html = response.get_data(as_text=True)
            phase_fragment = html.split(
                f'data-timeline-week-start="{phase_week["start"].isoformat()}"',
                1,
            )[1]
            phase_completion = float(
                re.search(r"data-week-completion>([\d.]+)%", phase_fragment).group(1)
            )
            later_fragment = phase_fragment.split('data-timeline-week-start="', 1)[1]
            later_completions = [
                float(value)
                for value in re.findall(r"data-week-completion>([\d.]+)%", later_fragment)
            ]
            self.assertNotIn("等待前段", later_fragment)
            self.assertEqual(phase_completion, 100.0)
            self.assertTrue(any(value < 100 for value in later_completions))
            storage._engine.dispose()

    def test_plan_page_defaults_to_last_watched_subject_and_an_unfinished_video(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.dict(
                os.environ,
                {
                    "E3_CACHE_DIR": temp_dir,
                    "E3_DATABASE_URL": "",
                    "E3_SESSION_COOKIE_SECURE": "0",
                },
            ):
                app = create_app()

            storage = app.extensions["e3_storage"]
            videos = storage.list_study_plan_videos_with_records()
            algorithm_videos = sorted(
                (video for video in videos if video["subject"] == "演算法"),
                key=lambda video: int(video["sequence"]),
            )
            first_video, next_video = algorithm_videos[:2]
            storage.update_study_plan_video_progress(
                video_id=int(first_video["id"]),
                watched_seconds=min(60.0, float(first_video["duration_seconds"]) / 2),
                expected_version=int(first_video["progress_version"]),
            )

            token = "study-plan-last-watched-session"
            storage.save_web_session(token, "test-admin", is_admin=True)
            from tests.security_helpers import csrf_client
            client = csrf_client(app)
            with client.session_transaction() as browser_session:
                browser_session["username"] = "test-admin"
                browser_session["session_token"] = token
                browser_session["is_admin"] = True

            continue_page = client.get("/admin/study-plan")
            continue_html = continue_page.get_data(as_text=True)
            self.assertEqual(continue_page.status_code, 200)
            self.assertIn('<option value="演算法" selected>', continue_html)
            self.assertRegex(
                continue_html,
                rf'<option value="{first_video["id"]}" selected data-sequence=',
            )
            partial_home = client.get("/admin/study-home")
            partial_home_html = partial_home.get_data(as_text=True)
            self.assertEqual(partial_home.status_code, 200)
            partial_continue_href = re.search(
                r'<a class="continue-button" href="([^"]+)">',
                partial_home_html,
            )
            self.assertIsNotNone(partial_continue_href)
            self.assertIn(
                f'video_id={first_video["id"]}',
                partial_continue_href.group(1),
            )

            refreshed_first_video = next(
                video
                for video in storage.list_study_plan_videos_with_records()
                if int(video["id"]) == int(first_video["id"])
            )
            completion_response = client.post(
                "/admin/study-plan/video-progress",
                json={
                    "video_id": int(refreshed_first_video["id"]),
                    "watched_seconds": float(refreshed_first_video["duration_seconds"]),
                    "expected_version": int(refreshed_first_video["progress_version"]),
                },
            )
            self.assertEqual(completion_response.status_code, 200)

            next_page = client.get("/admin/study-plan")
            next_html = next_page.get_data(as_text=True)
            self.assertIn('<option value="演算法" selected>', next_html)
            self.assertRegex(
                next_html,
                rf'<option value="{next_video["id"]}" selected data-sequence=',
            )
            completed_home = client.get("/admin/study-home")
            completed_home_html = completed_home.get_data(as_text=True)
            self.assertEqual(completed_home.status_code, 200)
            completed_continue_href = re.search(
                r'<a class="continue-button" href="([^"]+)">',
                completed_home_html,
            )
            self.assertIsNotNone(completed_continue_href)
            self.assertIn(
                f'video_id={next_video["id"]}',
                completed_continue_href.group(1),
            )
            self.assertNotIn(
                f'video_id={first_video["id"]}',
                completed_continue_href.group(1),
            )

            explicit_video_page = client.get(
                f'/admin/study-plan?video_id={first_video["id"]}'
            )
            explicit_video_html = explicit_video_page.get_data(as_text=True)
            self.assertIn('<option value="演算法" selected>', explicit_video_html)
            self.assertRegex(
                explicit_video_html,
                rf'<option value="{first_video["id"]}" selected data-sequence=',
            )
            storage._engine.dispose()

    def test_progress_summary_does_not_leave_time_behind_for_completed_videos(self):
        summary = _study_plan_progress_summary(
            [
                {"duration_seconds": 600, "watched_seconds": 596},
                {"duration_seconds": 900, "watched_seconds": 896},
            ]
        )

        self.assertEqual(summary["total_watched_seconds"], 1500)
        self.assertEqual(summary["completion"], 100)

    def test_home_subject_table_does_not_show_achieved_at_ninety_nine_point_five_percent(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.dict(
                os.environ,
                {
                    "E3_CACHE_DIR": temp_dir,
                    "E3_DATABASE_URL": "",
                    "E3_SESSION_COOKIE_SECURE": "0",
                },
            ):
                app = create_app()

            storage = app.extensions["e3_storage"]
            videos = storage.list_study_plan_videos_with_records()
            subject = videos[0]["subject"]
            subject_videos = [item for item in videos if item["subject"] == subject]
            subject_target = sum(float(item["duration_seconds"]) for item in subject_videos)
            remaining_gap = subject_target * 0.005
            for index, video in enumerate(subject_videos):
                watched_seconds = float(video["duration_seconds"])
                if index == len(subject_videos) - 1:
                    watched_seconds = max(0.0, watched_seconds - remaining_gap)
                storage.update_study_plan_video_progress(
                    video_id=int(video["id"]),
                    watched_seconds=watched_seconds,
                    expected_version=int(video["progress_version"]),
                )

            token = "subject-table-test-session"
            storage.save_web_session(token, "test-admin", is_admin=True)
            from tests.security_helpers import csrf_client
            client = csrf_client(app)
            with client.session_transaction() as browser_session:
                browser_session["username"] = "test-admin"
                browser_session["session_token"] = token
                browser_session["is_admin"] = True

            response = client.get("/admin/study-home")
            self.assertEqual(response.status_code, 200)
            home_html = response.get_data(as_text=True)
            subject_row = re.search(
                rf'<tr>\s*<td class="subject-name-cell">{re.escape(subject)}</td>(.*?)</tr>',
                home_html,
                re.DOTALL,
            )
            self.assertIsNotNone(subject_row)
            self.assertIn("99.5%", subject_row.group(1))
            self.assertNotIn("已達標", subject_row.group(1))
            self.assertIn("進行中", subject_row.group(1))
            storage._engine.dispose()

    def test_progress_week_follows_actual_completion_instead_of_calendar(self):
        week_rows = [
            {"number": 1, "target_seconds": 100, "watched_seconds": 100},
            {"number": 2, "target_seconds": 100, "watched_seconds": 35},
            {"number": 3, "target_seconds": 100, "watched_seconds": 0},
        ]

        self.assertEqual(_study_plan_progress_week(week_rows)["number"], 2)

    def test_progress_week_skips_flexible_weeks_and_stays_on_last_when_complete(self):
        week_rows = [
            {"number": 1, "target_seconds": 100, "watched_seconds": 100},
            {"number": 2, "target_seconds": 0, "watched_seconds": 0},
            {"number": 3, "target_seconds": 100, "watched_seconds": 100},
        ]

        self.assertEqual(_study_plan_progress_week(week_rows)["number"], 3)

    def test_today_progress_maps_mixed_subject_progress_by_daily_allocations(self):
        week_rows = [
            {
                "number": 5,
                "subject": "離散數學＋資料結構",
                "target_seconds": 400,
                "daily_recommendations": [
                    {
                        "label": "週一",
                        "date": "2026-07-27",
                        "allocations": {"離散數學": 100, "資料結構": 100},
                    },
                    {
                        "label": "週二",
                        "date": "2026-07-28",
                        "allocations": {"離散數學": 100, "資料結構": 100},
                    },
                ],
            }
        ]
        videos = [
            {
                "subject": "離散數學",
                "duration_seconds": 200,
                "watched_seconds": 150,
            },
            {
                "subject": "資料結構",
                "duration_seconds": 200,
                "watched_seconds": 50,
            },
        ]
        activity_events = [
            {"subject": "離散數學", "delta_seconds": 50},
            {"subject": "資料結構", "delta_seconds": 50},
        ]

        result = _study_plan_today_progress_days(week_rows, videos, activity_events)

        self.assertEqual(
            [(item["date"], item["minutes"]) for item in result],
            [("2026-07-27", 0.8), ("2026-07-28", 0.8)],
        )
        self.assertEqual(result[0]["before_completion"], 50)
        self.assertEqual(result[0]["after_completion"], 75)
        self.assertEqual(result[1]["before_completion"], 0)
        self.assertEqual(result[1]["after_completion"], 25)
        self.assertEqual(result[0]["week_before_completion"], 25)
        self.assertEqual(result[0]["week_after_completion"], 50)

    def test_today_progress_does_not_count_cross_subject_rewind_as_progress(self):
        week_rows = [
            {
                "number": 5,
                "subject": "離散數學＋資料結構",
                "target_seconds": 200,
                "daily_recommendations": [
                    {
                        "label": "週一",
                        "date": "2026-07-27",
                        "allocations": {"離散數學": 100, "資料結構": 100},
                    }
                ],
            }
        ]
        videos = [
            {
                "subject": "離散數學",
                "duration_seconds": 100,
                "watched_seconds": 0,
            },
            {
                "subject": "資料結構",
                "duration_seconds": 100,
                "watched_seconds": 100,
            },
        ]
        activity_events = [
            {"subject": "離散數學", "delta_seconds": -100},
            {"subject": "資料結構", "delta_seconds": 100},
        ]

        self.assertEqual(
            _study_plan_today_progress_days(week_rows, videos, activity_events),
            [],
        )

    def test_today_progress_is_shown_when_overall_progress_is_ahead(self):
        week_rows = [
            {
                "number": 1,
                "subject": "線性代數",
                "target_seconds": 100,
                "daily_recommendations": [
                    {
                        "label": "週一",
                        "date": "2026-07-27",
                        "allocations": {"線性代數": 100},
                    }
                ],
            }
        ]
        videos = [
            {
                "subject": "線性代數",
                "duration_seconds": 100,
                "watched_seconds": 100,
            }
        ]
        activity_events = [{"subject": "線性代數", "delta_seconds": 100}]

        result = _study_plan_today_progress_days(week_rows, videos, activity_events)

        self.assertEqual([(item["date"], item["minutes"]) for item in result], [("2026-07-27", 1.7)])

    def test_today_progress_can_include_today_schedule(self):
        week_rows = [
            {
                "number": 1,
                "subject": "線性代數",
                "target_seconds": 200,
                "daily_recommendations": [
                    {
                        "label": "週四",
                        "date": "2026-07-30",
                        "allocations": {"線性代數": 100},
                    },
                    {
                        "label": "週五",
                        "date": "2026-07-31",
                        "allocations": {"線性代數": 100},
                    },
                ],
            }
        ]
        videos = [
            {
                "subject": "線性代數",
                "duration_seconds": 200,
                "watched_seconds": 150,
            }
        ]
        activity_events = [{"subject": "線性代數", "delta_seconds": 100}]

        result = _study_plan_today_progress_days(week_rows, videos, activity_events)

        self.assertEqual(
            [(item["date"], item["minutes"]) for item in result],
            [("2026-07-30", 0.8), ("2026-07-31", 0.8)],
        )

    def test_interleaved_schedule_keeps_subject_targets_separate(self):
        weeks = _study_plan_schedule_definitions(STUDY_PLAN_VIDEO_INVENTORY)
        future_days = [
            day
            for week in weeks
            for day in week["daily_targets"]
            if day["date"].isoformat() >= "2026-07-27"
            and day["allocations"]
        ]

        self.assertEqual(future_days[0]["date"].isoformat(), "2026-07-27")
        self.assertLessEqual(
            sum(future_days[0]["allocations"].values()),
            3.5 * 60 * 60,
        )
        self.assertAlmostEqual(
            future_days[0]["allocations"]["離散數學"],
            future_days[1]["allocations"]["離散數學"],
            places=3,
        )
        self.assertAlmostEqual(
            future_days[0]["allocations"]["資料結構"],
            future_days[1]["allocations"]["資料結構"],
            places=3,
        )
        phase_one_subjects = set(future_days[0]["allocations"])
        phase_one_days = []
        for day in future_days:
            if set(day["allocations"]) != phase_one_subjects:
                break
            phase_one_days.append(day)
        self.assertTrue(phase_one_days)
        for day in phase_one_days:
            self.assertAlmostEqual(
                sum(day["allocations"].values()),
                sum(phase_one_days[0]["allocations"].values()),
                places=3,
            )
            self.assertAlmostEqual(
                day["allocations"]["離散數學"],
                phase_one_days[0]["allocations"]["離散數學"],
                places=3,
            )
            self.assertAlmostEqual(
                day["allocations"]["資料結構"],
                phase_one_days[0]["allocations"]["資料結構"],
                places=3,
            )
        phase_two_days = future_days[len(phase_one_days):]
        self.assertTrue(phase_two_days)
        self.assertNotEqual(
            set(phase_two_days[0]["allocations"]),
            phase_one_subjects,
        )
        for day in phase_two_days:
            self.assertEqual(
                set(day["allocations"]),
                set(phase_two_days[0]["allocations"]),
            )
            self.assertLessEqual(
                sum(day["allocations"].values()),
                3.5 * 60 * 60,
            )
            for subject, seconds in phase_two_days[0]["allocations"].items():
                self.assertAlmostEqual(
                    day["allocations"][subject],
                    seconds,
                    places=3,
                )
        self.assertEqual(future_days[-1]["date"].isoformat(), "2026-11-26")

        scheduled_by_subject = {}
        for day in future_days:
            for subject, seconds in day["allocations"].items():
                scheduled_by_subject[subject] = scheduled_by_subject.get(subject, 0.0) + seconds
        inventory_by_subject = {}
        for video in STUDY_PLAN_VIDEO_INVENTORY:
            subject = video["subject"]
            if subject == "線性代數":
                continue
            inventory_by_subject[subject] = inventory_by_subject.get(subject, 0.0) + float(
                video["duration_seconds"]
            )
        self.assertEqual(set(scheduled_by_subject), set(inventory_by_subject))
        for subject, target_seconds in inventory_by_subject.items():
            self.assertAlmostEqual(scheduled_by_subject[subject], target_seconds, places=3)

    def test_smart_replan_replaces_future_schedule_and_keeps_courses_separate(self):
        settings = {
            "start_date": "2026-08-03",
            "end_date": "2026-08-09",
            "weekday_minutes": 180,
            "weekend_minutes": 120,
            "baseline_by_subject": {"離散數學": 1200, "資料結構": 600},
            "subject_targets": {"離散數學": 7200, "資料結構": 7200},
        }

        weeks = _study_plan_schedule_definitions(STUDY_PLAN_VIDEO_INVENTORY, settings)
        replanned = next(week for week in weeks if week["start"].isoformat() == "2026-08-03")
        allocated = {}
        for day in replanned["daily_targets"]:
            for subject, seconds in day["allocations"].items():
                allocated[subject] = allocated.get(subject, 0.0) + seconds

        self.assertTrue(replanned["is_replanned"])
        self.assertEqual(replanned["credit_baselines"], settings["baseline_by_subject"])
        daily_subjects = [
            tuple(day["allocations"])
            for day in replanned["daily_targets"]
            if day["allocations"]
        ]
        self.assertTrue(all(len(subjects) == 1 for subjects in daily_subjects))
        self.assertEqual(daily_subjects[0], ("離散數學",))
        self.assertEqual(daily_subjects[-1], ("資料結構",))
        self.assertAlmostEqual(allocated["離散數學"], 7200, places=3)
        self.assertAlmostEqual(allocated["資料結構"], 7200, places=3)
        self.assertEqual(weeks[-1]["end"].isoformat(), "2026-08-09")

    def test_rest_day_moves_only_that_days_load_to_later_dates(self):
        settings = {
            "start_date": "2026-08-03",
            "end_date": "2026-08-09",
            "weekday_minutes": 180,
            "weekend_minutes": 120,
            "baseline_by_subject": {},
            "subject_targets": {"離散數學": 7 * 3600, "資料結構": 7 * 3600},
        }
        original = _study_plan_schedule_definitions(STUDY_PLAN_VIDEO_INVENTORY, settings)
        rested = _study_plan_schedule_definitions(
            STUDY_PLAN_VIDEO_INVENTORY,
            settings,
            ["2026-08-05"],
        )

        def days_by_date(weeks):
            return {
                day["date"].isoformat(): day
                for week in weeks
                for day in week["daily_targets"]
            }

        original_days = days_by_date(original)
        rested_days = days_by_date(rested)
        self.assertEqual(
            rested_days["2026-08-04"]["allocations"],
            original_days["2026-08-04"]["allocations"],
        )
        self.assertEqual(rested_days["2026-08-05"]["allocations"], {})
        self.assertTrue(rested_days["2026-08-05"]["is_rest_day"])
        self.assertEqual(rested_days["2026-08-05"]["focus"], "休息日")
        self.assertGreater(
            rested_days["2026-08-06"]["allocations"]["離散數學"],
            original_days["2026-08-06"]["allocations"]["離散數學"],
        )

        for subject in ("離散數學", "資料結構"):
            original_total = sum(
                day["allocations"].get(subject, 0) for day in original_days.values()
            )
            rested_total = sum(
                day["allocations"].get(subject, 0) for day in rested_days.values()
            )
            self.assertAlmostEqual(rested_total, original_total, places=3)

    def test_consecutive_rest_days_redistribute_once_and_preserve_total(self):
        settings = {
            "start_date": "2026-08-03",
            "end_date": "2026-08-09",
            "weekday_minutes": 60,
            "weekend_minutes": 60,
            "baseline_by_subject": {},
            "subject_targets": {"離散數學": 7 * 3600},
        }
        weeks = _study_plan_schedule_definitions(
            STUDY_PLAN_VIDEO_INVENTORY,
            settings,
            ["2026-08-04", "2026-08-05"],
        )
        days = {
            day["date"].isoformat(): day
            for week in weeks
            for day in week["daily_targets"]
        }

        self.assertTrue(days["2026-08-04"]["is_rest_day"])
        self.assertTrue(days["2026-08-05"]["is_rest_day"])
        self.assertEqual(days["2026-08-04"]["allocations"], {})
        self.assertEqual(days["2026-08-05"]["allocations"], {})
        for day_key in ("2026-08-06", "2026-08-07", "2026-08-08", "2026-08-09"):
            self.assertAlmostEqual(
                days[day_key]["allocations"]["離散數學"],
                1.5 * 3600,
                places=3,
            )
        self.assertAlmostEqual(
            sum(
                day["allocations"].get("離散數學", 0)
                for day_key, day in days.items()
                if "2026-08-03" <= day_key <= "2026-08-09"
            ),
            7 * 3600,
            places=3,
        )

    def test_last_day_cannot_be_rest_and_does_not_drop_planned_time(self):
        settings = {
            "start_date": "2026-08-03",
            "end_date": "2026-08-09",
            "weekday_minutes": 60,
            "weekend_minutes": 60,
            "baseline_by_subject": {},
            "subject_targets": {"離散數學": 7 * 3600},
        }
        weeks = _study_plan_schedule_definitions(
            STUDY_PLAN_VIDEO_INVENTORY,
            settings,
            ["2026-08-08", "2026-08-09"],
        )
        days = {
            day["date"].isoformat(): day
            for week in weeks
            for day in week["daily_targets"]
        }

        self.assertTrue(days["2026-08-08"]["is_rest_day"])
        self.assertFalse(days["2026-08-09"]["is_rest_day"])
        self.assertFalse(days["2026-08-09"]["can_be_rest_day"])
        self.assertAlmostEqual(
            days["2026-08-09"]["allocations"]["離散數學"],
            2 * 3600,
            places=3,
        )
        self.assertAlmostEqual(
            sum(
                day["allocations"].get("離散數學", 0)
                for day_key, day in days.items()
                if "2026-08-03" <= day_key <= "2026-08-09"
            ),
            7 * 3600,
            places=3,
        )

    def test_rest_day_never_crosses_into_a_new_replan_segment(self):
        settings = {
            "start_date": "2026-08-03",
            "end_date": "2026-08-09",
            "weekday_minutes": 60,
            "weekend_minutes": 60,
            "baseline_by_subject": {},
            "subject_targets": {"離散數學": 7 * 3600},
        }
        original = _study_plan_schedule_definitions(STUDY_PLAN_VIDEO_INVENTORY, settings)
        requested = _study_plan_schedule_definitions(
            STUDY_PLAN_VIDEO_INVENTORY,
            settings,
            ["2026-08-02"],
        )

        def by_date(weeks):
            return {
                day["date"].isoformat(): day
                for week in weeks
                for day in week["daily_targets"]
            }

        original_days = by_date(original)
        requested_days = by_date(requested)
        self.assertFalse(requested_days["2026-08-02"]["is_rest_day"])
        self.assertFalse(requested_days["2026-08-02"]["can_be_rest_day"])
        self.assertEqual(
            requested_days["2026-08-03"]["allocations"],
            original_days["2026-08-03"]["allocations"],
        )

    def test_admin_can_mark_a_selected_day_as_rest_day_and_restore_it(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.dict(
                os.environ,
                {
                    "E3_CACHE_DIR": temp_dir,
                    "E3_DATABASE_URL": "",
                    "E3_SESSION_COOKIE_SECURE": "0",
                },
            ):
                app = create_app()

            storage = app.extensions["e3_storage"]
            storage.save_study_plan_replan_settings(
                start_date="2026-09-01",
                end_date="2026-09-07",
                weekday_minutes=60,
                weekend_minutes=60,
                baseline_by_subject={},
                subject_targets={"離散數學": 7 * 3600},
            )
            token = "rest-day-test-session"
            storage.save_web_session(token, "test-admin", is_admin=True)
            from tests.security_helpers import csrf_client
            client = csrf_client(app)
            with client.session_transaction() as browser_session:
                browser_session["username"] = "test-admin"
                browser_session["session_token"] = token
                browser_session["is_admin"] = True

            with patch("e3_tracker.study.application._study_plan_business_date", return_value=date(2026, 9, 4)):
                response = client.post(
                    "/admin/study-plan/rest-day",
                    query_string={"subject": "離散數學", "study_date": "2026-09-03"},
                    data={"subject": "", "study_date": ""},
                    follow_redirects=True,
                )
                self.assertEqual(response.status_code, 200)
                html = response.get_data(as_text=True)
                self.assertIn("2026-09-03 已設為休息日", html)
                self.assertIn('aria-label="取消 2026-09-03 的休息日"', html)
                self.assertIn("將 2026-09-04 設為休息日", html)
                self.assertNotIn("將 2026-09-07 設為休息日", html)
                self.assertIn("休息日", html)
                self.assertEqual(storage.list_study_plan_rest_days(), ["2026-09-03"])

                restored = client.post(
                    "/admin/study-plan/rest-day",
                    data={
                        "action": "restore",
                        "subject": "離散數學",
                        "study_date": "2026-09-03",
                    },
                    follow_redirects=True,
                )
                self.assertEqual(restored.status_code, 200)
                self.assertIn("已恢復 2026-09-03 的原定進度", restored.get_data(as_text=True))
                self.assertEqual(storage.list_study_plan_rest_days(), [])

                older_incomplete = client.post(
                    "/admin/study-plan/rest-day",
                    data={"subject": "離散數學", "study_date": "2026-09-01"},
                    follow_redirects=True,
                )
                self.assertIn("2026-09-01 已設為休息日", older_incomplete.get_data(as_text=True))
                self.assertEqual(storage.list_study_plan_rest_days(), ["2026-09-01"])

                client.post(
                    "/admin/study-plan/rest-day",
                    data={
                        "action": "restore",
                        "subject": "離散數學",
                        "study_date": "2026-09-01",
                    },
                )
                self.assertEqual(storage.list_study_plan_rest_days(), [])

                malformed = client.post(
                    "/admin/study-plan/rest-day",
                    data={"subject": "離散數學", "study_date": "not-a-date"},
                    follow_redirects=True,
                )
                self.assertIn("休息日日期格式不正確", malformed.get_data(as_text=True))
                self.assertEqual(storage.list_study_plan_rest_days(), [])
            storage._engine.dispose()

    def test_admin_allows_partial_past_day_but_rejects_completed_day(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.dict(
                os.environ,
                {
                    "E3_CACHE_DIR": temp_dir,
                    "E3_DATABASE_URL": "",
                    "E3_SESSION_COOKIE_SECURE": "0",
                },
            ):
                app = create_app()

            storage = app.extensions["e3_storage"]
            storage.save_study_plan_replan_settings(
                start_date="2026-09-07",
                end_date="2026-09-13",
                weekday_minutes=60,
                weekend_minutes=60,
                baseline_by_subject={"離散數學": 0},
                subject_targets={"離散數學": 7 * 3600},
            )
            remaining_seconds = 5400.0
            # The extra 30 minutes of real progress carry to the next planned day.
            with patch.object(
                storage,
                "_now_iso",
                return_value="2026-09-07T12:00:00",
            ):
                for video in sorted(
                    (
                        video
                        for video in storage.list_study_plan_videos_with_records()
                        if video["subject"] == "離散數學"
                    ),
                    key=lambda video: int(video["sequence"]),
                ):
                    watched_seconds = min(float(video["duration_seconds"]), remaining_seconds)
                    storage.update_study_plan_video_progress(
                        video_id=int(video["id"]),
                        watched_seconds=watched_seconds,
                        expected_version=int(video["progress_version"]),
                    )
                    remaining_seconds -= watched_seconds
                    if remaining_seconds <= 0.001:
                        break
            self.assertLessEqual(remaining_seconds, 0.001)

            token = "completed-rest-day-test-session"
            storage.save_web_session(token, "test-admin", is_admin=True)
            from tests.security_helpers import csrf_client
            client = csrf_client(app)
            with client.session_transaction() as browser_session:
                browser_session["username"] = "test-admin"
                browser_session["session_token"] = token
                browser_session["is_admin"] = True

            with patch(
                "e3_tracker.study.application._study_plan_business_date",
                return_value=date(2026, 9, 8),
            ):
                today_html = client.get("/admin/study-plan").get_data(as_text=True)
                self.assertIn(
                    'id="plan-day-2026-09-08" data-timeline-day-date="2026-09-08" '
                    'style="--day-progress:50.0%"',
                    today_html,
                )

            with patch("e3_tracker.study.application._study_plan_business_date", return_value=date(2026, 9, 10)):
                page = client.get("/admin/study-plan")
                html = page.get_data(as_text=True)
                self.assertNotIn("將 2026-09-07 設為休息日", html)
                self.assertIn("將 2026-09-08 設為休息日", html)

                rejected = client.post(
                    "/admin/study-plan/rest-day",
                    data={"subject": "離散數學", "study_date": "2026-09-07"},
                    follow_redirects=True,
                )
                self.assertIn("該日進度已完成", rejected.get_data(as_text=True))
                self.assertEqual(storage.list_study_plan_rest_days(), [])

                partial = client.post(
                    "/admin/study-plan/rest-day",
                    data={"subject": "離散數學", "study_date": "2026-09-08"},
                    follow_redirects=True,
                )
                self.assertIn("2026-09-08 已設為休息日", partial.get_data(as_text=True))
                self.assertEqual(storage.list_study_plan_rest_days(), ["2026-09-08"])
            storage._engine.dispose()

    def test_progress_race_compares_watched_time_with_target_time(self):
        race = _study_plan_progress_race(65 * 60, 71.5 * 60, 520 * 60)

        self.assertEqual(race["actual_percent"], 12.5)
        self.assertEqual(race["target_percent"], 13.8)
        self.assertEqual(race["watched_hours"], 65)
        self.assertEqual(race["target_hours"], 71.5)
        self.assertEqual(race["delta_hours"], -6.5)
        self.assertEqual(race["state"], "behind")
        self.assertEqual(race["status_label"], "落後 6 小時 30 分鐘")
        self.assertEqual(race["state_label"], "落後計畫")
        self.assertEqual(race["gap_start"], race["runner_position"])
        self.assertAlmostEqual(race["gap_width"], 1.3, places=1)

    def test_progress_race_handles_ahead_progress(self):
        race = _study_plan_progress_race(91.75 * 60, 71.5 * 60, 520 * 60)

        self.assertEqual(race["state"], "early")
        self.assertEqual(race["state_label"], "超前計畫")
        self.assertEqual(race["status_label"], "領先 20 小時 15 分鐘")
        self.assertEqual(race["headline_value"], "20.2")
        self.assertEqual(race["headline_unit"], "小時領先")
        self.assertEqual(race["gap_start"], race["plan_position"])
        self.assertGreater(race["gap_width"], 0)

    def test_progress_race_treats_any_unfinished_today_target_as_behind(self):
        within_today = _study_plan_progress_race(
            83.3 * 60,
            85.7 * 60,
            520 * 60,
            3.44 * 60,
        )
        beyond_today = _study_plan_progress_race(
            82.2 * 60,
            85.7 * 60,
            520 * 60,
            3.44 * 60,
        )

        self.assertEqual(within_today["state"], "behind")
        self.assertEqual(within_today["state_label"], "落後計畫")
        self.assertEqual(within_today["status_label"], "落後 2 小時 24 分鐘")
        self.assertEqual(within_today["today_target_label"], "3 小時 26 分鐘")
        self.assertEqual(beyond_today["state"], "behind")

    def test_progress_race_keeps_edge_markers_visible(self):
        start = _study_plan_progress_race(0, 0, 100)
        finish = _study_plan_progress_race(100, 100, 100)

        self.assertEqual(start["runner_position"], 2.5)
        self.assertEqual(start["plan_position"], 2.5)
        self.assertEqual(finish["runner_position"], 97.5)
        self.assertEqual(finish["plan_position"], 97.5)
        self.assertEqual(finish["state"], "active")
        self.assertEqual(finish["status_label"], "與計畫同步")
        self.assertEqual(finish["gap_width"], 0)

    def test_pace_history_reports_daily_signed_cumulative_hour_delta(self):
        week_rows = [
            {
                "daily_recommendations": [
                    {"date": "2026-08-01", "target_seconds": 3600},
                    {"date": "2026-08-02", "target_seconds": 3600},
                    {"date": "2026-08-03", "target_seconds": 3600},
                ]
            }
        ]
        snapshots = [
            {"day": "2026-08-01", "total_watched_seconds": 4 * 3600},
            {"day": "2026-08-02", "total_watched_seconds": 4 * 3600},
        ]

        history = _study_plan_pace_history(
            week_rows,
            snapshots,
            today=date(2026, 8, 3),
            current_watched_minutes=2 * 60,
        )

        self.assertEqual([row["delta_hours"] for row in history["rows"]], [3.0, 2.0, -1.0])
        self.assertEqual([row["value_label"] for row in history["rows"]], ["+3.0", "+2.0", "-1.0"])
        self.assertEqual(history["latest_state"], "behind")
        self.assertEqual(history["trend_label"], "相較 8/1 惡化 4.0 小時")

    def test_pace_history_formats_zero_without_negative_zero(self):
        history = _study_plan_pace_history(
            [{
                "daily_recommendations": [{
                    "date": "2026-11-19",
                    "target_seconds": 3600.01,
                }]
            }],
            [],
            today=date(2026, 11, 19),
            current_watched_minutes=60,
        )

        self.assertEqual(history["rows"][-1]["value_label"], "0.0")
        self.assertEqual(history["latest_label"], "0.0h")
        self.assertIn("準時", history["rows"][-1]["accessible_label"])

    def test_pace_history_carries_last_snapshot_across_days_without_updates(self):
        history = _study_plan_pace_history(
            [
                {
                    "daily_recommendations": [
                        {"date": "2026-08-01", "target_seconds": 3600},
                        {"date": "2026-08-02", "target_seconds": 3600},
                        {"date": "2026-08-03", "target_seconds": 3600},
                    ]
                }
            ],
            [{"day": "2026-08-01", "total_watched_seconds": 4 * 3600}],
            today=date(2026, 8, 3),
            current_watched_minutes=4 * 60,
        )

        self.assertEqual([row["delta_hours"] for row in history["rows"]], [3.0, 2.0, 1.0])
        self.assertTrue(history["rows"][-1]["is_today"])

    def test_study_pages_render_daily_pace_history(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.dict(
                os.environ,
                {
                    "E3_CACHE_DIR": temp_dir,
                    "E3_DATABASE_URL": "",
                    "E3_SESSION_COOKIE_SECURE": "0",
                },
            ), patch(
                "e3_tracker.study.application._study_plan_business_date",
                return_value=date(2026, 8, 3),
            ):
                app = create_app()
            storage = app.extensions["e3_storage"]
            try:
                token = "pace-history-test-session"
                storage.save_web_session(token, "test-admin", is_admin=True)
                from tests.security_helpers import csrf_client
                client = csrf_client(app)
                with client.session_transaction() as browser_session:
                    browser_session["username"] = "test-admin"
                    browser_session["session_token"] = token
                    browser_session["is_admin"] = True

                for path in ("/study-progress", "/admin/study-home"):
                    response = client.get(path)
                    page = response.get_data(as_text=True)
                    self.assertEqual(response.status_code, 200)
                    self.assertIn("每日領先／落後曲線", page)
                    for redundant_copy in (
                        "每日累計觀看時間",
                        "以早上 8:00 作為每日切割點",
                        "藍線為本週所有影片的淨觀看進度",
                        "以影片觀看時間統計，不含練習與複習時間",
                        "透明記錄每一天的投入",
                        "先完成今天安排",
                        "以每日影片觀看進度換算",
                    ):
                        self.assertNotIn(redundant_copy, page)
                    self.assertIn('class="pace-history-chart"', page)
                    self.assertIn("目前差距", page)
            finally:
                storage._engine.dispose()

    def test_incomplete_subject_with_an_overdue_week_is_behind(self):
        state, label = _study_plan_subject_status(
            [
                {
                    "start": "2026-06-29",
                    "end": "2026-07-05",
                    "completion": 100,
                    "state": "complete",
                    "state_label": "已達標",
                },
                {
                    "start": "2026-07-20",
                    "end": "2026-07-26",
                    "completion": 94.9,
                    "state": "behind",
                    "state_label": "待補",
                },
            ],
            date(2026, 7, 27),
            completion=94.9,
            watched_seconds=0,
        )

        self.assertEqual((state, label), ("behind", "待補"))

    def test_subject_status_uses_its_own_displayed_progress(self):
        mixed_week = [
            {
                "start": "2026-07-27",
                "end": "2026-08-02",
                "completion": 100,
                "state": "complete",
                "state_label": "已達標",
            }
        ]

        active_state = _study_plan_subject_status(
            mixed_week,
            date(2026, 8, 2),
            completion=13.9,
            watched_seconds=11 * 3600,
        )
        state, label = _study_plan_subject_status(
            [],
            date(2026, 7, 27),
            completion=100.0,
            watched_seconds=100,
        )

        self.assertEqual(active_state, ("active", "進行中"))
        self.assertEqual((state, label), ("complete", "已達標"))

    def test_summary_is_weighted_by_video_duration(self):
        summary = _study_plan_progress_summary(
            [
                {"duration_seconds": 100, "watched_seconds": 50},
                {"duration_seconds": 300, "watched_seconds": 150},
            ]
        )

        self.assertEqual(summary["total_target_seconds"], 400)
        self.assertEqual(summary["total_watched_seconds"], 200)
        self.assertEqual(summary["completion"], 50)
        self.assertEqual(summary["completed_videos"], 0)
        self.assertEqual(summary["video_completion"], 0)

    def test_summary_clamps_positions_to_video_duration(self):
        summary = _study_plan_progress_summary(
            [{"duration_seconds": 120, "watched_seconds": 999}]
        )

        self.assertEqual(summary["total_watched_seconds"], 120)
        self.assertEqual(summary["completion"], 100)
        self.assertEqual(summary["completed_videos"], 1)

    def test_near_end_completion_uses_same_tolerance_as_summary(self):
        watched = 99.6
        self.assertEqual(_study_plan_video_completion(100, watched), 100)

        summary = _study_plan_progress_summary(
            [{"duration_seconds": 100, "watched_seconds": watched}]
        )
        self.assertEqual(summary["completion"], 100)
        self.assertEqual(summary["completed_videos"], 1)
        self.assertEqual(summary["video_completion"], 100)

    def test_invalid_numeric_values_do_not_poison_totals(self):
        summary = _study_plan_progress_summary(
            [
                {"duration_seconds": math.inf, "watched_seconds": 20},
                {"duration_seconds": 100, "watched_seconds": math.nan},
                {"duration_seconds": -50, "watched_seconds": -10},
            ]
        )

        self.assertEqual(summary["total_target_seconds"], 100)
        self.assertEqual(summary["total_watched_seconds"], 0)
        self.assertEqual(summary["completion"], 0)
        self.assertTrue(math.isfinite(summary["completion"]))

    @patch("e3_tracker.study.application._study_plan_business_date", return_value=date(2026, 6, 29))
    @patch("e3_tracker.platform.storage.PersistentStorage._now_iso", lambda _storage: "2026-06-29T03:00:00")
    def test_progress_api_and_rendered_summary_use_the_same_completion_rule(self, clock):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.dict(
                os.environ,
                {
                    "E3_CACHE_DIR": temp_dir,
                    "E3_DATABASE_URL": "",
                    "E3_SESSION_COOKIE_SECURE": "0",
                },
            ):
                app = create_app()

            storage = app.extensions["e3_storage"]
            first_video = storage.list_study_plan_videos_with_records()[0]
            token = "study-plan-test-session"
            storage.save_web_session(token, "test-admin", is_admin=True)
            from tests.security_helpers import csrf_client
            client = csrf_client(app)
            with client.session_transaction() as browser_session:
                browser_session["username"] = "test-admin"
                browser_session["session_token"] = token
                browser_session["is_admin"] = True

            response = client.post(
                "/admin/study-plan/video-progress",
                json={
                    "video_id": first_video["id"],
                    "watched_seconds": first_video["duration_seconds"] - 2,
                    "expected_version": first_video["progress_version"],
                },
            )
            self.assertEqual(response.status_code, 200)
            payload = response.get_json()
            self.assertEqual(payload["completion"], 100)
            self.assertEqual(payload["summary"]["completed_videos"], 1)
            self.assertEqual(payload["progress_version"], 1)
            self.assertIn("today_task_videos", payload)
            self.assertEqual(payload["current_week"]["start"], "2026-06-29")
            self.assertNotIn(
                int(first_video["id"]),
                {int(video["id"]) for video in payload["today_task_videos"]},
            )
            current_day_subjects = payload["current_week"]["daily_recommendations"][0]["subject_progress"]
            self.assertEqual(
                [item["name"] for item in current_day_subjects],
                ["線性代數"],
            )
            self.assertIn("remaining_hours", payload["current_week"])

            stale_response = client.post(
                "/admin/study-plan/video-progress",
                json={
                    "video_id": first_video["id"],
                    "watched_seconds": 10,
                    "expected_version": 0,
                },
            )
            self.assertEqual(stale_response.status_code, 200)
            stale_payload = stale_response.get_json()
            self.assertTrue(stale_payload["stale"])
            self.assertEqual(stale_payload["progress_version"], 1)
            self.assertEqual(
                stale_payload["watched_seconds"],
                first_video["duration_seconds"] - 2,
            )

            rewind_response = client.post(
                "/admin/study-plan/video-progress",
                json={
                    "video_id": first_video["id"],
                    "watched_seconds": 10,
                    "expected_version": stale_payload["progress_version"],
                },
            )
            self.assertEqual(rewind_response.status_code, 200)
            rewind_payload = rewind_response.get_json()
            self.assertFalse(rewind_payload["stale"])
            self.assertEqual(rewind_payload["progress_version"], 2)
            self.assertEqual(rewind_payload["watched_seconds"], 10)

            page = client.get("/admin/study-plan")
            self.assertEqual(page.status_code, 200)
            plan_html = page.get_data(as_text=True)
            self.assertIn("片長加權完成率", plan_html)
            self.assertIn("離散數學＋資料結構", plan_html)
            self.assertIn("每日總時數與進度", plan_html)
            self.assertIn('class="week-daily"', plan_html)
            self.assertIn('data-timeline-day-date="2026-07-27"', plan_html)
            self.assertIn("本週目標", plan_html)
            self.assertIn("尚需完成", plan_html)
            self.assertIn("週完成率", plan_html)
            self.assertNotIn("日均", plan_html)
            self.assertIn("2026-06-29 至 2026-07-05", plan_html)
            self.assertIn("本週剩餘", plan_html)
            self.assertNotIn("每日影片上限", plan_html)
            self.assertIn('data-day-subject="線性代數"', plan_html)
            self.assertNotIn("彈性日", plan_html)
            self.assertIn("2026-11-30", plan_html)

            home_page = client.get("/admin/study-home")
            self.assertEqual(home_page.status_code, 200)
            home_html = home_page.get_data(as_text=True)
            self.assertIn("進度追趕賽", home_html)
            self.assertIn("今日任務", home_html)
            self.assertIn("進度分析", home_html)
            self.assertIn("data-study-calendar", home_html)
            self.assertIn("data-calendar-modal", home_html)
            self.assertIn("DAILY ACTIVITY", home_html)
            self.assertIn(first_video["title"], home_html)
            self.assertIn(f"繼續 {first_video['subject']}", home_html)
            self.assertNotIn("calendar-legend-gradient", home_html)
            self.assertIn("applyHeatColor", home_html)
            self.assertNotIn("學習旅程地圖", home_html)
            home_calendar_match = re.search(
                r'<script[^>]* type="application/json" data-calendar-data>(.*?)</script>',
                home_html,
                re.DOTALL,
            )
            self.assertIsNotNone(home_calendar_match)
            home_calendar = json.loads(home_calendar_match.group(1))
            learning_day = clock.return_value.isoformat()
            today_entry = next(
                item for item in home_calendar["days"] if item["date"] == learning_day
            )
            self.assertEqual(today_entry["activities"][0]["title"], first_video["title"])

            public_page = client.get("/study-progress")
            self.assertEqual(public_page.status_code, 200)
            public_html = public_page.get_data(as_text=True)
            self.assertIn("截至今天應看", public_html)
            self.assertIn("觀看時數", public_html)
            self.assertIn("data-public-study-calendar", public_html)
            self.assertIn("data-public-calendar-modal", public_html)
            self.assertIn("data-public-calendar-average", public_html)
            self.assertIn("影片觀看時間", public_html)
            self.assertIn("實際學習時間", public_html)
            self.assertIn("learning_seconds", public_html)
            self.assertIn(first_video["title"], public_html)
            self.assertNotIn("public-calendar-legend-gradient", public_html)
            self.assertIn("applyHeatColor", public_html)
            self.assertNotIn("目前已看的時間", public_html)
            public_calendar_match = re.search(
                r'<script[^>]* type="application/json" data-public-calendar-data>(.*?)</script>',
                public_html,
                re.DOTALL,
            )
            self.assertIsNotNone(public_calendar_match)
            public_calendar = json.loads(public_calendar_match.group(1))
            public_today_entry = next(
                item for item in public_calendar["days"] if item["date"] == learning_day
            )
            self.assertEqual(public_today_entry["activities"][0]["title"], first_video["title"])
            storage._engine.dispose()

    @patch("e3_tracker.study.application._study_plan_business_date", return_value=date(2026, 9, 3))
    def test_progress_api_refreshes_all_subject_candidates_after_video_ends(self, _business_date):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.dict(
                os.environ,
                {
                    "E3_CACHE_DIR": temp_dir,
                    "E3_DATABASE_URL": "",
                    "E3_SESSION_COOKIE_SECURE": "0",
                },
            ):
                app = create_app()

            storage = app.extensions["e3_storage"]
            videos = storage.list_study_plan_videos_with_records()
            for video in videos:
                if video["subject"] != "線性代數":
                    continue
                storage.update_study_plan_video_progress(
                    video_id=int(video["id"]),
                    watched_seconds=float(video["duration_seconds"]),
                    expected_version=int(video["progress_version"]),
                )

            token = "study-plan-refresh-candidates-session"
            storage.save_web_session(token, "test-admin", is_admin=True)
            from tests.security_helpers import csrf_client
            client = csrf_client(app)
            with client.session_transaction() as browser_session:
                browser_session["username"] = "test-admin"
                browser_session["session_token"] = token
                browser_session["is_admin"] = True

            page = client.get("/admin/study-plan")
            match = re.search(
                r'<script[^>]* type="application/json" id="today-task-videos-data">(.*?)</script>',
                page.get_data(as_text=True),
                re.DOTALL,
            )
            self.assertIsNotNone(match)
            initial_tasks = json.loads(match.group(1))
            self.assertGreaterEqual(len(initial_tasks), 2)
            self.assertEqual(
                {video["subject"] for video in initial_tasks[:2]},
                {"離散數學", "資料結構"},
            )

            completed_task = initial_tasks[0]
            completed_video = next(
                video
                for video in storage.list_study_plan_videos_with_records()
                if int(video["id"]) == int(completed_task["id"])
            )
            response = client.post(
                "/admin/study-plan/video-progress",
                json={
                    "video_id": completed_video["id"],
                    "watched_seconds": completed_video["duration_seconds"],
                    "expected_version": completed_video["progress_version"],
                },
            )

            self.assertEqual(response.status_code, 200)
            refreshed_tasks = response.get_json()["today_task_videos"]
            self.assertGreaterEqual(len(refreshed_tasks), 2)
            self.assertNotIn(
                int(completed_task["id"]),
                {int(video["id"]) for video in refreshed_tasks},
            )
            self.assertEqual(
                {video["subject"] for video in refreshed_tasks[:2]},
                {"離散數學", "資料結構"},
            )
            storage._engine.dispose()

    def test_video_markers_and_smart_replan_endpoints(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch.dict(
                os.environ,
                {
                    "E3_CACHE_DIR": temp_dir,
                    "E3_DATABASE_URL": "",
                    "E3_SESSION_COOKIE_SECURE": "0",
                },
            ):
                app = create_app()

            storage = app.extensions["e3_storage"]
            first_video = storage.list_study_plan_videos_with_records()[0]
            token = "study-plan-feature-session"
            storage.save_web_session(token, "test-admin", is_admin=True)
            from tests.security_helpers import csrf_client
            client = csrf_client(app)
            with client.session_transaction() as browser_session:
                browser_session["username"] = "test-admin"
                browser_session["session_token"] = token
                browser_session["is_admin"] = True

            marker_response = client.post(
                "/admin/study-plan/video-markers",
                json={
                    "video_id": first_video["id"],
                    "playback_seconds": 123.4,
                    "note": "特徵值推導",
                },
            )
            self.assertEqual(marker_response.status_code, 200)
            marker = marker_response.get_json()["marker"]
            self.assertEqual(marker["note"], "特徵值推導")
            self.assertAlmostEqual(marker["playback_seconds"], 123.4)

            edit_response = client.patch(
                f"/admin/study-plan/video-markers/{marker['id']}",
                json={"note": "特徵向量與基底轉換"},
            )
            self.assertEqual(edit_response.status_code, 200)
            marker = edit_response.get_json()["marker"]
            self.assertEqual(marker["note"], "特徵向量與基底轉換")

            missing_edit = client.patch(
                "/admin/study-plan/video-markers/999999",
                json={"note": "不存在"},
            )
            self.assertEqual(missing_edit.status_code, 404)

            marker_page = client.get(
                f"/admin/study-plan?subject={first_video['subject']}&video_id={first_video['id']}"
            )
            marker_html = marker_page.get_data(as_text=True)
            self.assertIn("影片關鍵點", marker_html)
            self.assertIn("video-markers-data", marker_html)
            self.assertIn('id="focus-mode-toggle"', marker_html)
            self.assertIn('id="focus-marker-save"', marker_html)
            self.assertIn("startMarkerEdit", marker_html)
            self.assertIn("flashMarkerSuccess", marker_html)
            self.assertIn("requestFullscreen", marker_html)
            self.assertIn("fs: 0", marker_html)
            self.assertIn("playsinline: 1", marker_html)
            self.assertIn('id="video-end-screen"', marker_html)
            self.assertIn('id="today-task-videos-data"', marker_html)
            self.assertIn("showVideoEndScreen", marker_html)
            self.assertIn("saveProgress('ended', false).finally(showVideoEndScreen)", marker_html)
            self.assertIn("playTodayTaskVideo", marker_html)
            today_task_match = re.search(
                r'<script[^>]* type="application/json" id="today-task-videos-data">(.*?)</script>',
                marker_html,
                re.DOTALL,
            )
            self.assertIsNotNone(today_task_match)
            today_task_videos = json.loads(today_task_match.group(1))
            self.assertTrue(today_task_videos)
            self.assertTrue(all(float(video["completion"]) < 100 for video in today_task_videos))
            self.assertTrue(all("youtube_video_id" in video for video in today_task_videos))
            self.assertIn("liveOption.dataset.complete !== 'true'", marker_html)
            self.assertNotIn("String(video.id || '') !== currentId", marker_html)
            self.assertIn("taskVideo.completion = Math.min(100", marker_html)
            self.assertNotIn("&& Boolean(String(video.youtube_video_id", marker_html)
            self.assertIn("尚未連結 YouTube", marker_html)
            self.assertIn("grid-template-columns:repeat(auto-fit,minmax(158px,1fr))", marker_html)
            self.assertNotIn(".video-end-list { min-height:0; display:flex", marker_html)
            self.assertIn("candidates.forEach(function (video, index)", marker_html)
            self.assertIn("index === 0 ? ' is-primary' : ''", marker_html)
            self.assertIn("播放下一部", marker_html)
            self.assertIn(".player-frame:fullscreen .video-end-card.is-primary", marker_html)

            completed_candidate = today_task_videos[0]
            completed_video = next(
                video
                for video in storage.list_study_plan_videos_with_records()
                if int(video["id"]) == int(completed_candidate["id"])
            )
            storage.upsert_study_plan_video_record(
                video_id=int(completed_video["id"]),
                watched_seconds=float(completed_video["duration_seconds"]),
                notes="",
            )
            refreshed_page = client.get(
                f"/admin/study-plan?subject={first_video['subject']}&video_id={first_video['id']}"
            )
            refreshed_match = re.search(
                r'<script[^>]* type="application/json" id="today-task-videos-data">(.*?)</script>',
                refreshed_page.get_data(as_text=True),
                re.DOTALL,
            )
            self.assertIsNotNone(refreshed_match)
            refreshed_tasks = json.loads(refreshed_match.group(1))
            self.assertNotIn(
                int(completed_candidate["id"]),
                {int(video["id"]) for video in refreshed_tasks},
            )
            marker_match = re.search(
                r'<script[^>]* type="application/json" id="video-markers-data">(.*?)</script>',
                marker_html,
                re.DOTALL,
            )
            self.assertIsNotNone(marker_match)
            rendered_markers = json.loads(marker_match.group(1))
            self.assertEqual(rendered_markers[0]["note"], "特徵向量與基底轉換")

            delete_response = client.delete(f"/admin/study-plan/video-markers/{marker['id']}")
            self.assertEqual(delete_response.status_code, 200)
            self.assertEqual(storage.list_study_plan_video_markers(video_ids=[first_video["id"]]), [])

            today = _study_plan_business_date()
            next_monday = today - timedelta(days=today.weekday()) + timedelta(days=7)
            target_day = next_monday + timedelta(days=27)
            replan_response = client.post(
                "/admin/study-plan/replan",
                data={
                    "subject": first_video["subject"],
                    "end_date": target_day.isoformat(),
                    "weekday_hours": "3",
                    "weekend_hours": "2",
                },
                follow_redirects=True,
            )
            self.assertEqual(replan_response.status_code, 200)
            replan_html = replan_response.get_data(as_text=True)
            self.assertIn("智慧重排已套用", replan_html)
            self.assertIn(target_day.isoformat(), replan_html)
            self.assertIn("恢復原始計畫", replan_html)
            saved_settings = storage.get_study_plan_replan_settings()
            self.assertIsNotNone(saved_settings)
            self.assertEqual(saved_settings["start_date"], next_monday.isoformat())
            self.assertEqual(saved_settings["end_date"], target_day.isoformat())
            self.assertTrue(saved_settings["subject_targets"])
            storage._engine.dispose()


if __name__ == "__main__":
    unittest.main()
