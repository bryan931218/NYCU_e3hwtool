"""Short-lived replies only. No chat transcripts or delayed pushes."""
import time
from concurrent.futures import ThreadPoolExecutor
from threading import BoundedSemaphore

from e3_tracker.assignments.domain.notifications import digest


class AssistantDelivery:
    def __init__(self, app, assistant):
        self.app = app
        self.assistant = assistant
        self.storage = assistant.storage
        self.pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix='line-answers')
        self.slots = BoundedSemaphore(48)

    def available(self, owner):
        return self.assistant.available(owner)

    def conversation(self, owner, target):
        # Successive questions can share a delivery window. Clearing, opting out
        # or rebinding invalidates all private replies still in the queue.
        revision, context = self.assistant.state.read(owner, digest(target))
        return context.get('conversation', revision)

    def receive(self, event, target, question, *, postback=False, unsend=False):
        if not self.assistant.enabled:
            return
        token = event.get('replyToken')
        if not unsend and (not token or event.get('deliveryContext', {}).get('isRedelivery')):
            return
        try:
            started = time.monotonic()
            owner = self.storage.line_reminder_owner(digest(target))
            if not self.available(owner):
                return
            event_id = event.get('webhookEventId') or (event.get('message') or {}).get('id')
            if event_id and not self.storage.consume_security_limit(f'line-question:{event_id}', 1, 600):
                return
            # Complete local state changes in arrival order, even for a batch of events.
            try:
                answer = self.assistant.handle(question, target, postback=postback, unsend=unsend)
            except ValueError:
                answer = self.assistant.reply('作業、綁定或設定已變更，請重新查詢後再試。')
            except Exception:
                self.app.logger.warning('LINE assistant could not answer this request')
                answer = self.assistant.reply('這次查詢暫時無法完成，請稍後再試。')
            if unsend or not answer:
                return
            if not self.slots.acquire(blocking=False):
                self.app.logger.warning('LINE assistant reply capacity reached')
                return
            try:
                version = self.conversation(owner, target)
                self.pool.submit(self._send, target, owner, token, answer, started, version)
            except Exception:
                self.slots.release()
                raise
        except Exception:
            self.app.logger.warning('LINE assistant request unavailable')

    def _send(self, target, owner, token, answer, started, version):
        try:
            if (not self.available(owner) or time.monotonic() - started >= 45
                    or self.storage.line_reminder_owner(digest(target)) != owner):
                return
            if version and self.conversation(owner, target) != version:
                return
            self.assistant.service.line_request('reply', {'replyToken': token, 'messages': [answer]})
        except Exception:
            self.app.logger.warning('LINE assistant reply unavailable')
        finally:
            self.slots.release()
