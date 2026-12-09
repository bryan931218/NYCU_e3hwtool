"""Administration routes and their feature helpers."""

from e3_tracker.platform.services.traffic import ACTIVITY_RETENTION_DAYS, is_recent_activity_event
from e3_tracker.platform.services.traffic_trends import build_traffic_trend
from e3_tracker.platform.services.account_identity import AccountIdentities
from e3_tracker.platform.page_analytics import build_page_sources, clear_page_sources
from e3_tracker.assignments.services.admin_analytics import analytics_window, build_assignment_analytics, build_account_engagement
from e3_tracker.assignments.domain.notification_activity import NOTIFICATION_ACTION_LABELS
from e3_tracker.assignments.domain.usage import FEATURE_LABELS, student_identity
from e3_tracker.assignments.domain.student_directory import build_student_directory, student_information
import json
import time
from collections import Counter
from datetime import datetime, timedelta
from typing import Optional
from flask import abort, flash, redirect, render_template, render_template_string, request, url_for
from e3_tracker.platform.constants import TAIPEI_TZ


ACTION_LABELS = {
    **NOTIFICATION_ACTION_LABELS,
    **{f"usage_{key}": label for key, label in FEATURE_LABELS.items()},
    "login_success": "登入成功",
    "login_failed": "登入失敗",
    "logout": "登出",
    "guest_login": "訪客登入",
    "guest_import": "匯入訪客資料",
    "refresh_assignments": "更新作業資料",
    "course_announcements_refresh": "更新課程公告",
    "course_mail_refresh": "更新課程信件",
    "course_files_refresh": "整理課程附件",
    "download_excel": "匯出 Excel",
    "export_calendar": "匯出日曆",
    "google_sync": "同步 Google 日曆",
    "ui-event": "操作事件",
}


def _action_description(action: str) -> str:
    action = action or "-"
    return ACTION_LABELS.get(action, action.replace("_", " "))


def _fmt_ts(ts: Optional[float]) -> str:
    if not ts:
        return "-"
    try:
        dt = datetime.fromtimestamp(ts, tz=TAIPEI_TZ)
    except (OSError, OverflowError, TypeError, ValueError):
        return "-"
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def _account_rows(traffic_users, profiles, identities, memberships, now):
    student_directory = build_student_directory(profiles)
    known_users = {identities.key(row["username"]) for row in traffic_users}
    rows = [{**row, "last_seen": _fmt_ts(row.get("last_seen"))} for row in traffic_users]
    rows.extend(
        {
            "username": profile["username"],
            "profile_name": profile["profile_name"] or "",
            "student_number": profile["student_number"] or "",
            "count": 0,
            "online": False,
            "last_seen": "-",
        }
        for profile in profiles
        if identities.key(profile["username"]) not in known_users
        and not profile["username"].startswith("Session-")
    )
    for row in rows:
        key = identities.key(row["username"])
        row["academic"] = student_directory.get(key) or {
            **student_information(key), "sync_status": "等待背景同步",
        }
        related = [memberships[name] for name in identities.members(row["username"]) if name in memberships]
        member = min(related, key=lambda item: item["joined_at"]) if related else None
        row["joined_at"] = _fmt_ts(member["joined_at"]) if member else "-"
        row["is_new_user"] = bool(member and member["is_new"] and 0 <= now - member["joined_at"] < 7 * 86400)
    return rows


def _activity_context(storage, profiles, before=None):
    student_numbers = {row["username"]: row["student_number"] or "" for row in profiles}
    page = storage.recent_activity_events(101, before_id=before)
    formatted_events = []
    detail_keys = ("info", "course", "message", "target", "action_detail")
    hidden_keys = {"username", "is_guest", "is_admin", "site", "activity_only", "is_new_user", "login_method", *detail_keys}
    for ev in page[:100]:
        meta = ev.get("meta") or {}
        event_hidden_keys = hidden_keys
        if ev.get("action") == "login_failed":
            event_hidden_keys = hidden_keys | {"attempted_username", "login_method", "login_stage", "error_code", "response_page", "response_notice", "response_form", "response_menu", "response_trace", "auth_step", "api_code"}
        detail_parts = []
        for key in detail_keys:
            if meta.get(key):
                label = {"course": "課程：", "target": "對象："}.get(key, "")
                detail_parts.append(f"{label}{meta[key]}")
        extra = {key: value for key, value in meta.items() if key not in event_hidden_keys}
        if extra:
            detail_parts.append(json.dumps(extra, ensure_ascii=False, default=str))
        status = ev.get("status") or "info"
        formatted_events.append({
            "ts": _fmt_ts(ev.get("ts")),
            "ip": ev.get("ip") or "-",
            "status": status,
            "status_label": {"success": "成功", "error": "失敗", "info": "操作", "start": "處理中"}.get(status, "操作"),
            "username": meta.get("username") or (meta.get("attempted_username") if ev.get("action") == "login_failed" else None) or ("訪客" if meta.get("is_guest") else "-"),
            "student_number": student_numbers.get(meta.get("username"), ""),
            "description": _action_description(ev.get("action")),
            "is_new_user": ev.get("action") == "login_success" and meta.get("is_new_user") is True and not meta.get("is_guest"),
            "details": "；".join(detail_parts),
        })
    return {
        "events": formatted_events,
        "activity_retention_days": ACTIVITY_RETENTION_DAYS,
        "activity_before": before,
        "activity_next": page[99]["id"] if len(page) > 100 else None,
        "activity_updated_at": _fmt_ts(time.time()),
    }


def register_administration_routes(*,
    ADMIN_FEEDBACK_TEMPLATE,
    ANNOUNCEMENTS_TEMPLATE,
    FEEDBACK_TEMPLATE,
    TRAFFIC_TEMPLATE,
    add_announcement,
    add_feedback_entry,
    app,
    app_home_url,
    current_stats_version,
    current_user,
    delete_announcement_entry,
    list_admin_view_options,
    list_feedback_entries,
    load_announcements,
    login_required,
    record_ui_event,
    storage,
    support_email,
    traffic_tracker,
    update_feedback_status_entry,
    usage_stats,
):
    @app.get("/admin/traffic/activity")
    @login_required
    def admin_recent_activity():
        if not current_user().get("is_admin"):
            abort(403)
        context = _activity_context(storage, storage.list_user_profiles())
        # Keep the dashboard filters in history links built by the fragment.
        query = {
            key: request.args[key]
            for key in ("range", "start", "end", "trend", "usage_range", "source_days", "view_user")
            if key in request.args
        }

        def traffic_link(**changes):
            return url_for("admin_traffic", **{**query, **changes})

        return render_template("shared/components/admin_recent_activity.html", traffic_link=traffic_link, **context)

    @app.get("/admin/traffic/accounts")
    @login_required
    def admin_traffic_accounts():
        if not current_user().get("is_admin"):
            abort(403)
        profiles = storage.list_user_profiles()
        rows = _account_rows(
            traffic_tracker.user_breakdown(), profiles, AccountIdentities(profiles),
            storage.assignment_membership_snapshot(profiles), time.time(),
        )
        return render_template("shared/components/admin_traffic_accounts.html", user_rows=rows), 200, {
            "Cache-Control": "private, no-store",
        }

    @app.route("/admin/traffic", methods=["GET"])
    @login_required
    def admin_traffic():
        user = current_user()
        if not user or not user.get("is_admin"):
            flash("僅限管理員瀏覽流量資訊。", "error")
            return redirect(url_for("index"))
        admin_view_options = list_admin_view_options()
        profiles = storage.list_user_profiles()
        identities = AccountIdentities(profiles)
        memberships = storage.assignment_membership_snapshot(profiles)
        now = time.time()
        for option in admin_view_options:
            profile = identities.profile(option["username"])
            option["profile_name"] = profile["profile_name"]
            option["student_number"] = profile["student_number"]
        selected_view_username = user["username"]
        requested_view_username = (request.args.get("view_user") or "").strip()
        if requested_view_username:
            valid_usernames = {item["username"] for item in admin_view_options}
            if requested_view_username in valid_usernames:
                selected_view_username = requested_view_username

        user_breakdown = traffic_tracker.user_breakdown()
        ip_overview = traffic_tracker.ip_summary()
        guest_overview = traffic_tracker.guest_summary()
        raw_events = traffic_tracker.recent_events(500)
        filtered_events = [
            ev
            for ev in raw_events
            if is_recent_activity_event(ev)
        ]
        activity_before = request.args.get("activity_before", type=int)
        if activity_before is not None and not 0 < activity_before <= 9223372036854775807:
            activity_before = None
        activity = _activity_context(storage, profiles, activity_before)
        trend = build_traffic_trend(
            traffic_tracker.hourly_series(), traffic_tracker.hourly_buckets(),
            filtered_events, request.args,
            memberships=[{**memberships[profile['username']],
                          'identity_key': student_identity(profile) or memberships[profile['username']]['identity_key']}
                         for profile in profiles if profile['username'] in memberships],
            daily_counts=storage.assignment_daily_user_counts(start=storage.assignment_daily_tracking_start_day()),
            daily_users=storage.assignment_daily_user_identities,
            identity_key=identities.key,
        )
        action_counter: Counter = Counter()
        for ev in filtered_events:
            action_counter[ev.get("action") or "-"] += 1
        top_actions = [{"action": _action_description(action), "count": count} for action, count in action_counter.most_common(5)]
        recent_unique_keys = set()
        for ev in raw_events:
            meta = ev.get("meta") or {}
            username = meta.get("username")
            if username and not meta.get("is_guest"):
                recent_unique_keys.add(identities.key(username))
            elif not username and ev.get("ip"):
                recent_unique_keys.add(ev.get("ip"))
        summary = {
            "unique_users": len(user_breakdown),
            "online_users": sum(1 for entry in user_breakdown if entry["online"]),
            "recent_unique_users": len(recent_unique_keys),
            "last_event": _fmt_ts(filtered_events[-1].get("ts")) if filtered_events else "-",
            "last_action": _action_description(filtered_events[-1].get("action")) if filtered_events else "-",
            "event_samples": len(filtered_events),
        }
        if user_breakdown:
            summary["top_user"] = user_breakdown[0]["username"]
            summary["top_user_count"] = user_breakdown[0]["count"]
        else:
            summary["top_user"] = "-"
            summary["top_user_count"] = 0
        summary["ip_total_hits"] = ip_overview["total"]
        summary["unique_ips"] = ip_overview["unique"]
        summary["online_ips"] = ip_overview["online"]
        summary["guest_total"] = guest_overview.get("total", 0)
        summary["guest_online"] = guest_overview.get("online", 0)
        account_rows = _account_rows(user_breakdown, profiles, identities, memberships, now)
        window = analytics_window(request.args)
        usage_snapshot = storage.assignment_usage_snapshot(window["start"], window["end"], daily_start=window['daily_start'])
        analytics = build_assignment_analytics(usage_snapshot, window)
        engagement = build_account_engagement(usage_snapshot, memberships, window)
        ga4 = app.extensions["e3_google_analytics"].status()
        traffic_query = {**trend["query"], "trend": trend["resolution"], "usage_range": window["range"]}
        try:
            source_days = int(request.args.get("source_days", "30"))
        except ValueError:
            source_days = 30
        if source_days not in {1, 7, 30, 90}:
            source_days = 30
        source_end = datetime.fromtimestamp(now, tz=TAIPEI_TZ).replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)
        page_sources = None if ga4["reports_ready"] else build_page_sources(
            storage, since=(source_end - timedelta(days=source_days)).timestamp(), until=source_end.timestamp())
        traffic_query["source_days"] = source_days
        if activity_before is not None:
            traffic_query["activity_before"] = activity_before
        if requested_view_username in {item["username"] for item in admin_view_options}:
            traffic_query["view_user"] = requested_view_username

        def traffic_link(**changes):
            return url_for("admin_traffic", **{**traffic_query, **changes})

        return render_template_string(
            TRAFFIC_TEMPLATE,
            stats=usage_stats(),
            stats_version=current_stats_version(),
            user_rows=account_rows,
            generated_at=_fmt_ts(time.time()),
            admin_user=user,
            trend=trend,
            top_actions=top_actions,
            top_users=account_rows[:min(5, len(user_breakdown))],
            summary=summary,
            assignment_analytics=analytics,
            account_engagement=engagement,
            ga4=ga4,
            page_sources=page_sources,
            source_share_url=app_home_url,
            source_days=source_days,
            traffic_query=traffic_query,
            traffic_link=traffic_link,
            ip_summary=ip_overview,
            admin_view_options=admin_view_options,
            selected_view_username=selected_view_username,
            **activity,
        )

    @app.route("/admin/traffic/reset", methods=["POST"])
    @login_required
    def admin_traffic_reset():
        user = current_user()
        if not user or not user.get("is_admin"):
            flash("僅限管理員操作。", "error")
            return redirect(url_for("index"))
        traffic_tracker.reset()
        storage.clear_assignment_usage()
        clear_page_sources(storage)
        flash("已清除所有流量統計與累積訪問次數。", "success")
        record_ui_event("reset_traffic", "success")
        return redirect(url_for("admin_traffic"))

    @app.post("/admin/traffic/reset-user")
    @login_required
    def admin_traffic_reset_user():
        user = current_user()
        if not user or not user.get("is_admin"):
            flash("僅限管理員操作。", "error")
            return redirect(url_for("index"))
        target = (request.form.get("username") or "").strip()
        if not target:
            flash("請提供要清除統計的帳號名稱。", "warning")
            return redirect(url_for("admin_traffic"))
        removed = traffic_tracker.remove_user_stats(target)
        deleted_events = storage.delete_traffic_events_for_user(target)
        deleted_usage = storage.clear_assignment_usage(target)
        deleted_pages = clear_page_sources(storage, target)
        if removed or deleted_events or deleted_usage or deleted_pages:
            flash(f"已清除 {target} 的統計與事件紀錄（移除 {deleted_events} 筆事件）。", "success")
            record_ui_event("reset_traffic_user", meta={"target": target, "events_removed": deleted_events})
        else:
            flash("找不到對應的統計資料，未執行變更。", "info")
        return redirect(url_for("admin_traffic"))

    @app.route("/admin/feedback", methods=["GET", "POST"])
    @login_required
    def admin_feedback():
        user = current_user()
        if not user or not user.get("is_admin"):
            flash("僅限管理員操作。", "error")
            return redirect(url_for("index"))
        if request.method == "POST":
            feedback_id = request.form.get("id")
            status = request.form.get("status", "open")
            if update_feedback_status_entry(feedback_id, status):
                flash("狀態已更新。", "success")
            else:
                flash("更新失敗，請稍後再試。", "error")
            return redirect(url_for("admin_feedback"))
        feedback_items = list_feedback_entries()
        open_count = sum(1 for item in feedback_items if (item.get("status") or "open") == "open")
        return render_template_string(
            ADMIN_FEEDBACK_TEMPLATE,
            admin_user=user,
            feedback_entries=feedback_items,
            open_count=open_count,
        )

    @app.route("/admin/announcements", methods=["GET", "POST"])
    @login_required
    def admin_announcements():
        user = current_user()
        if not user or not user.get("is_admin"):
            flash("僅限管理員操作。", "error")
            return redirect(url_for("index"))
        if request.method == "POST":
            title = request.form.get("title", "").strip()
            content = request.form.get("content", "").strip()
            if not title or not content:
                flash("請輸入公告標題與內容。", "error")
            else:
                add_announcement(title, content, user["username"])
                flash("公告已發布。", "success")
                return redirect(url_for("admin_announcements"))
        return render_template_string(
            ANNOUNCEMENTS_TEMPLATE,
            admin_user=user,
            announcements=load_announcements(),
        )

    @app.post("/admin/announcements/<announcement_id>/delete")
    @login_required
    def delete_announcement(announcement_id: str):
        user = current_user()
        if not user or not user.get("is_admin"):
            flash("僅限管理員操作。", "error")
            return redirect(url_for("index"))
        if delete_announcement_entry(announcement_id):
            flash("公告已刪除。", "info")
        else:
            flash("找不到指定的公告。", "error")
        return redirect(url_for("admin_announcements"))

    @app.route("/feedback", methods=["GET", "POST"])
    def feedback():
        user = current_user()
        if request.method == "POST":
            message = request.form.get("message", "")
            email = request.form.get("email", "")
            name = request.form.get("name", "")
            username = user["username"] if user else name
            feedback_id = add_feedback_entry(message, email, username)
            if feedback_id:
                flash("已收到回報，感謝你的意見！", "success")
                record_ui_event("feedback_submitted", "success", {"feedback_id": feedback_id})
                return redirect(url_for("feedback"))
            flash("請輸入回報內容。", "error")
        return render_template_string(
            FEEDBACK_TEMPLATE,
            admin_user=user,
            support_email=support_email,
            stats=usage_stats(),
            stats_version=current_stats_version(),
        )


    return (
        admin_traffic,
        admin_traffic_reset,
        admin_traffic_reset_user,
        admin_feedback,
        admin_announcements,
        delete_announcement,
        feedback,
        )
