"""Web Push / LINE delivery and periodic E3 polling, independent of page visits."""

import json
import logging
import os
import threading
import time
import uuid
from urllib.parse import quote, urljoin
from e3_tracker.assignments.domain.assignment_actions import assignment_path, safe_assignment_url, tonight_time
from e3_tracker.assignments.domain.line_daily import message as daily_message, window as daily_window
from e3_tracker.assignments.services.line_daily import build_report

import requests
from e3_tracker.assignments.domain.notifications import (
    active_assignments,
    semester_assignments,
    is_assignment_graded,
    validate_subscription,
)
from e3_tracker.assignments.services.collector import (
    current_semester_key,
    annotate_result_semesters,
)

logger = logging.getLogger(__name__)


class NoRedirectSession(requests.Session):
    def request(self, *args, **kwargs):
        kwargs["allow_redirects"] = False
        return super().request(*args, **kwargs)


class NotificationService:
    def __init__(self, storage, *, app_home_url):
        self.storage = storage
        self.home_url = app_home_url
        self.vapid_private = os.getenv("E3_PUSH_VAPID_PRIVATE_KEY", "").strip()
        self.vapid_public = os.getenv("E3_PUSH_VAPID_PUBLIC_KEY", "").strip()
        self.vapid_subject = os.getenv("E3_PUSH_VAPID_SUBJECT", "").strip()
        self.line_token = os.getenv("E3_LINE_CHANNEL_ACCESS_TOKEN", "").strip()
        self.line_secret = os.getenv("E3_LINE_CHANNEL_SECRET", "").strip()
        self.line_bot_id = os.getenv("E3_LINE_BOT_BASIC_ID", "").strip()
        self.stop = threading.Event()
        self.course_message_services = {}
        self.actions = None

    @property
    def browser_ready(self):
        return bool(self.vapid_private and self.vapid_public and self.vapid_subject)

    @property
    def line_ready(self):
        return bool(self.line_token and self.line_secret and self.line_bot_id)

    def capabilities(self):
        return {
            "browser_ready": self.browser_ready,
            "vapid_public_key": self.vapid_public if self.browser_ready else "",
            "line_ready": self.line_ready,
            "line_friend_url": (
                f"https://line.me/R/ti/p/{quote(self.line_bot_id, safe='@')}"
                if self.line_ready
                else ""
            ),
        }

    def observe(self, username, result, *, baseline=False):
        annotate_result_semesters(result)
        self.storage.observe_notification_assignments(
            username, result, current_semester_key(), baseline=baseline
        )

    def line_request(self, method, payload, retry_key=None):
        headers = {"Authorization": f"Bearer {self.line_token}", "Content-Type": "application/json"}
        if retry_key:
            headers["X-Line-Retry-Key"] = retry_key
        response = requests.post(
            f"https://api.line.me/v2/bot/message/{method}",
            data=json.dumps(payload, ensure_ascii=False).encode('utf-8'),
            headers=headers,
            timeout=10,
            allow_redirects=False,
        )
        if (
            retry_key
            and response.status_code == 409
            and response.headers.get("x-line-accepted-request-id")
        ):
            return
        response.raise_for_status()

    def reply_linked(self, reply_token):
        self.line_request(
            "reply",
            {
                "replyToken": reply_token,
                "messages": [
                    {
                        "type": "text",
                        "text": "E3 帳號已綁定。你可以在 LINE 設定作業提醒，或傳送「找附件 關鍵字」搜尋課程附件。",
                        "quickReply": {"items": [{"type": "action", "action": {
                            "type": "message", "label": "設定提醒", "text": "設定作業提醒",
                        }}, {"type": "action", "action": {"type": "message", "label": "找附件", "text": "找附件"}},
                            {"type":"action","action":{"type":"message","label":"預覽日報","text":"日報"}}]},
                    }
                ],
            },
        )

    def deliver(self, job, payload, target):
        if job['channel']=='line' and payload.get('kind')=='line_daily':
            self.line_request('push',{'to':target,'messages':[daily_message(payload['report'],self.home_url)]},
                              str(uuid.UUID(job['id'][:32])))
            return
        public = {key: payload[key] for key in ("title", "body", "url")}
        public["tag"] = job["event_key"]
        task = assignment_path(payload.get("assignment_url"), payload.get("semester_key"))
        if task:
            public["url"] = task
        if job["channel"] == "line":
            destination = urljoin(self.home_url.rstrip('/') + '/', public['url'].lstrip('/'))
            text = f"{payload['title']}\n\n{payload['body']}\n\n查看詳情\n{destination}"
            message = {'type': 'text', 'text': text}
            if payload.get('kind') == 'graded':
                url = destination if task else safe_assignment_url(payload.get('assignment_url'))
                if url:
                    message['text'] = f"{payload['title']}\n\n{payload['body']}\n\n查看評分\n{url}"
                    message['quickReply'] = {'items': [{'type': 'action', 'action': {
                        'type': 'uri', 'label': '查看評分', 'uri': url,
                    }}]}
            if self.actions and payload.get('kind') in {'new', 'due', 'scheduled'} and not payload.get('custom_todo'):
                key = payload.get('uid_hash')
                actions = []
                try:
                    reminder = tonight_time(time.time(), payload.get('due_ts'))
                    if not payload.get('due_ts') or reminder < payload['due_ts']:
                        from datetime import datetime
                        from e3_tracker.platform.constants import TAIPEI_TZ
                        local = datetime.fromtimestamp(reminder, TAIPEI_TZ)
                        today = datetime.fromtimestamp(time.time(), TAIPEI_TZ)
                        label = '1 小時後提醒' if local.hour != 20 else '今晚再提醒' if local.date() == today.date() else '明晚再提醒'
                        actions.append({'type': 'postback', 'label': label, 'data': self.actions.action_data(job), 'displayText': label})
                except ValueError:
                    pass
                picker = self.actions.line_picker(job, payload.get('due_ts'))
                if picker:
                    actions.append(picker)
                url = destination if task else safe_assignment_url(payload.get('assignment_url'))
                if url:
                    actions.append({'type': 'uri', 'label': '開啟作業', 'uri': url})
                    message['text'] += '\n\n開啟作業\n' + url
                if actions:
                    message['quickReply'] = {'items': [{'type': 'action', 'action': action} for action in actions]}
                message['text'] += '\n\n網頁安排／管理提醒\n' + urljoin(self.home_url, f'/assignments/plan?uid={key}') + '\nLINE 選擇的時間以台灣時間為準。'
            if payload.get('line_detail'):
                from e3_tracker.assignments.domain.line_notifications import line_detail_messages
                if task:
                    payload = {**payload, 'task_destination': destination}
                messages = line_detail_messages(payload, message.get('quickReply'))
            else:
                messages = [message]
            self.line_request(
                "push",
                {"to": target, "messages": messages},
                str(uuid.UUID(job["id"][:32])),
            )
        else:
            from pywebpush import webpush

            with NoRedirectSession() as transport:
                webpush(
                    validate_subscription(target),
                    data=json.dumps(public, ensure_ascii=False),
                    vapid_private_key=self.vapid_private,
                    vapid_claims={"sub": self.vapid_subject},
                    ttl=max(1, min(3600, int(job["expires_at"] - time.time()))),
                    timeout=10,
                    requests_session=transport,
                )

    def send_test(self, username, channel, endpoint_hash=""):
        if not (self.browser_ready if channel == "browser" else self.line_ready):
            raise ValueError("通知服務尚未啟用")
        target = self.storage.notification_test_target(username, channel, endpoint_hash)
        if not target:
            raise ValueError("請先啟用此裝置或綁定 LINE")
        identifier = uuid.uuid4().hex
        try:
            self.deliver(
                {
                    "id": identifier,
                    "event_key": f"test:{identifier}",
                    "channel": channel,
                    "expires_at": time.time() + 600,
                },
                {"title": "E3 通知測試", "body": "這是你的通知測試訊息。", "url": "/"},
                target,
            )
        except Exception:
            raise RuntimeError("notification_test_failed") from None
        return f"test:{identifier}"

    def dispatch(self, *, now=None):
        now = time.time() if now is None else now
        for job in self.storage.claim_notification_jobs(now):
            username = None
            try:
                delivery = self.storage.notification_delivery(job)
                if not delivery:
                    self.storage.finish_notification_job(job, "cancelled", now=now)
                    continue
                username, prefs, payload, target = delivery
                ready = (
                    self.browser_ready
                    if job["channel"] == "browser"
                    else self.line_ready
                )
                if not ready:
                    self.storage.finish_notification_job(
                        job, "pending", "not_configured", now=now
                    )
                    continue

                if payload.get('kind') == 'line_daily':
                    schedule = daily_window(prefs,now)
                    if not schedule or schedule[0]!=payload['day']:
                        self.storage.finish_notification_job(job,'cancelled',now=now)
                        continue
                    report = build_report(self,username,now)
                    current = self.storage.notification_delivery(job)
                    if (not current or current[0]!=username or current[3]!=target or not report['available']
                            or (current[1].get('daily_quiet') and not report['important'])):
                        self.storage.finish_notification_job(job,'cancelled',now=now)
                        continue
                    payload['report'] = report
                elif payload.get('kind') == 'deadline_change':
                    from e3_tracker.assignments.persistence.assignment_actions import deadline_proposals
                    from e3_tracker.assignments.domain.assignment_actions import source_version
                    proposal = self.storage.assignment_action_records(username, deadline_proposals).get(payload['proposal_id'])
                    source = self.course_message_services.get(proposal['kind']) if proposal else None
                    messages = source.storage.load_course_announcements(username, proposal['semester'])['items'] if source else []
                    valid = proposal and proposal['state'] == 'pending' and any(item['key'] == proposal['message_key'] and
                        source_version(item) == proposal['source_version'] for item in messages)
                    valid = valid and proposal['semester'] == current_semester_key() and any(
                        str(item['course_id']) == str(proposal['course_id']) for item in self.actions.items(username).values())
                    if not valid:
                        self.storage.finish_notification_job(job, 'cancelled', now=now)
                        continue
                elif payload.get('kind') in {'new_announcement', 'new_mail'}:
                    source = self.course_message_services.get(payload['message_kind'])
                    cache = source.storage.load_course_announcements(username, payload['semester']) if source else {}
                    if payload['semester'] != current_semester_key() or not any(item['key'] == payload['message_key'] for item in cache.get('items', [])):
                        self.storage.finish_notification_job(job, 'cancelled', now=now)
                        continue
                    if job['channel'] == 'line':
                        message_item = next(item for item in cache['items'] if item['key'] == payload['message_key'])
                        detail = message_item
                        if 'content' not in detail:
                            user = self.storage.notification_content_user(username, now)
                            if user:
                                try:
                                    content = source.content(user, message_item)
                                except Exception:
                                    if job.get('attempts', 1) < 3:
                                        raise
                                    content = {'unavailable': True}
                                updated = source.storage.update_course_announcement(username, payload['semester'], message_item['key'], content=content,
                                    expected_version=(message_item.get('title'), message_item.get('updated_ts')))
                                if updated is None:
                                    raise ValueError('course_message_changed')
                                detail = {**message_item, **content}
                            else:
                                detail = {**message_item, 'unavailable': True}
                        payload['line_detail'] = detail
                elif payload.get("custom_todo"):
                    item = self.storage.get_custom_todo(
                        username, payload.get("custom_uid", "")
                    )
                    if not item or int(item.get("due_ts") or 0) != int(
                        payload.get("due_ts") or 0
                    ):
                        self.storage.finish_notification_job(job, "cancelled", now=now)
                        continue
                elif payload.get("kind") != "site_announcement":
                    cache = self.storage.load_user_cache(username) or {}
                    result = cache.get("result") or {}
                    annotate_result_semesters(result)
                    from e3_tracker.assignments.domain.assignment_actions import effective_result
                    result = effective_result(result, self.storage.personal_deadline_overrides(username), self.storage.assignment_uid, now=now)
                    selector = semester_assignments if payload.get('kind') == 'graded' else active_assignments
                    items = selector(
                        result,
                        (payload.get('semester') if payload['kind'] == 'scheduled' else None) or current_semester_key(),
                        self.storage.assignment_uid,
                        self.storage.load_user_preferences(username).get(
                            "ignored_assignment_uids", []
                        ),
                    )
                    item = items.get(payload["uid_hash"])
                    if not item or (payload['kind'] == 'graded' and not is_assignment_graded(item)) or (
                        payload["kind"] == 'due'
                        and item.get("due_ts") != payload["due_ts"]
                    ):
                        self.storage.finish_notification_job(job, "cancelled", now=now)
                        continue
                    if payload['kind'] == 'scheduled':
                        from e3_tracker.assignments.persistence.assignment_actions import work_plans
                        plan = self.storage.assignment_action_records(username, work_plans).get(payload['plan_id'])
                        if not plan or plan['state'] != 'pending' or (item.get('due_ts') and
                                (item['due_ts'] <= now or plan['start_ts'] >= item['due_ts'])):
                            self.storage.finish_notification_job(job, 'cancelled', now=now)
                            continue
                        from e3_tracker.assignments.domain.notifications import notification_payload
                        payload = {**payload, **notification_payload(item, 'due'), 'title': 'E3｜你安排的作業提醒',
                                   'kind': 'scheduled', 'url': payload['url'], 'due_ts': item.get('due_ts')}
                    elif payload['kind'] in {'new', 'graded'}:
                        from e3_tracker.assignments.domain.notifications import notification_payload
                        payload = {**payload, **notification_payload(item, payload['kind'],
                                   include_grading_details=job['channel'] == 'line')}
                    payload['assignment_url'] = safe_assignment_url(item.get('url'))
                    payload['semester_key'] = item.get('semester_key')
                    if job['channel'] == 'line':
                        detail = item.get('description')
                        if not isinstance(detail, dict):
                            try:
                                detail = self._assignment_description(username, item, now)
                            except Exception:
                                if job.get('attempts', 1) < 3:
                                    raise
                                detail = {'unavailable': True}
                        if payload['kind'] == 'graded':
                            from e3_tracker.assignments.domain.notifications import published_grade_text
                            grade = published_grade_text(item)
                            detail = {**detail, 'content': '\n\n'.join(filter(None, [f'分數：{grade}' if grade else '',
                                f"評語：{item['feedback_text']}" if item.get('feedback_text') else '', detail.get('content')]))}
                        payload['line_detail'] = {**item, **detail}

                if job['channel'] == 'line' and payload.get('line_detail'):
                    current = self.storage.notification_delivery(job)
                    if not current or current[0] != username or current[3] != target:
                        self.storage.finish_notification_job(job, 'cancelled', now=now)
                        continue
                self.deliver(job, payload, target)
                self.storage.finish_notification_job(job, "sent", now=now)
            except Exception as exc:
                response = getattr(exc, "response", None)
                status = (
                    response.status_code
                    if response is not None
                    else getattr(exc, "status_code", None)
                )
                if job["channel"] == "browser" and status in (404, 410):
                    if username:
                        self.storage.remove_push_subscription(
                            username, job["target_hash"]
                        )
                    self.storage.finish_notification_job(
                        job, "cancelled", "subscription_expired", now=now
                    )
                else:
                    self.storage.finish_notification_job(
                        job, "pending", "delivery_failed", now=now
                    )
                logger.warning(
                    "Assignment notification delivery failed (%s)", job["channel"]
                )

    def _assignment_description(self, username, item, now):
        from e3_tracker.assignments.domain.course_announcements import moodle_url
        from e3_tracker.assignments.domain.parsing import assignment_description
        from e3_tracker.assignments.services.course_announcements import news_client
        source = self.course_message_services.get('announcements')
        user = self.storage.notification_content_user(username, now)
        url = moodle_url(item.get('url', ''), source.base_url, '/mod/assign/view.php', 'id') if source else None
        if not user or not url:
            return {'unavailable': True}
        client = news_client(source.base_url, user, timeout=8, deadline=time.monotonic() + 12,
                             courses=[{'id': item['course_id']}] if item.get('course_id') else None)
        try:
            return assignment_description(client.get(url), url)
        finally:
            client.close()

    def refresh_once(self, fetch_assignments_for, save_cache):
        for username in self.storage.notification_users():
            try:
                user = self.storage.notification_sync_user(username, time.time())
                if user:
                    result, excel = fetch_assignments_for(user)
                    if result.get("errors"):
                        self.storage.notification_sync_error(username)
                    else:
                        save_cache(username, result, excel)
                    self.refresh_course_messages(user, result)
            except Exception:
                self.storage.notification_sync_error(username)
                logger.warning("Assignment notification refresh failed")

    def scan_once(self):
        for username in self.storage.notification_users():
            try:
                cache = self.storage.load_user_cache(username) or {}
                if cache.get("result"):
                    self.observe(username, cache["result"])
            except Exception:
                logger.warning("Assignment notification scan will retry")
        if self.line_ready:
            try:
                self.storage.queue_line_daily(time.time())
            except Exception:
                logger.warning('LINE daily scheduling will retry')
        self.dispatch()

    def baseline_course_messages(self, username):
        semester = current_semester_key()
        for kind, source in self.course_message_services.items():
            items = source.storage.load_course_announcements(username, semester)['items']
            self.storage.baseline_course_message_notifications(username, kind, semester, items)

    def refresh_course_messages(self, user, result):
        from flask import current_app
        prefs = self.storage.notification_preferences(user['username'])['preferences']
        annotate_result_semesters(result)
        semester = current_semester_key()
        courses = [course for course in result.get('courses', []) if course.get('semester_key') == semester][:30]
        if not courses:
            return
        for kind, source in self.course_message_services.items():
            preference = 'new_mail' if kind == 'mail' else 'new_announcement'
            if not (prefs.get(preference) or prefs.get('deadline_changes')) or not source.slots.acquire(blocking=False):
                continue
            try:
                attempt = source.storage.claim_course_announcement_refresh(user['username'], semester)
                if attempt is None:
                    source.slots.release()
                    continue
            except Exception:
                source.slots.release()
                raise
            source._refresh(current_app._get_current_object(), user, semester, courses, attempt)
            if prefs.get('deadline_changes') and self.actions:
                messages = source.storage.load_course_announcements(user['username'], semester)['items']
                # One fresh body per source per poll bounds school requests and avoids page-load work.
                fresh = [item for item in messages if time.time()-86400 < (item.get('updated_ts') or 0) <= time.time()+300]
                missing = next((item for item in fresh if 'content' not in item), None)
                if missing:
                    try:
                        content = source.content(user, missing)
                        source.storage.update_course_announcement(user['username'], semester, missing['key'], content=content,
                            expected_version=(missing.get('title'), missing.get('updated_ts')))
                    except Exception:
                        logger.warning('Deadline source body will retry')
                for message in source.storage.load_course_announcements(user['username'], semester)['items']:
                    if message.get('updated_ts') and time.time()-86400 < message['updated_ts'] <= time.time()+300:
                        self.actions.proposals(user['username'], kind, semester, message, notify=True)

    def tick(self, fetch_assignments_for, save_cache):
        self.refresh_once(fetch_assignments_for, save_cache)
        self.scan_once()

    def start(self, app, fetch_assignments_for, save_cache):
        if os.getenv("E3_NOTIFICATIONS_WORKER", "1").lower() in {
            "0",
            "false",
            "off",
        } or not (self.browser_ready or self.line_ready):
            return

        def run(callback):
            while not self.stop.wait(60):
                try:
                    with app.app_context():
                        callback()
                except Exception:
                    logger.warning("Assignment notification worker will retry")

        for name, callback in (
            ("assignment-notifications", self.scan_once),
            (
                "assignment-notification-sync",
                lambda: self.refresh_once(fetch_assignments_for, save_cache),
            ),
        ):
            threading.Thread(
                target=run, args=(callback,), name=name, daemon=True
            ).start()
