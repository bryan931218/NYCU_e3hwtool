"""A binding-scoped opt-in and short-lived references, shared by web processes."""
import json
import secrets
import time

from sqlalchemy import delete, insert, select, update

from e3_tracker.platform.persistence.core_schema import users_table
from .notification_schema import line_assistant as state, line_bindings


class AssistantState:
    def __init__(self, storage):
        self.storage = storage

    def read(self, owner, target_hash):
        with self.storage._lock, self.storage._engine.connect() as conn:
            row = conn.execute(select(state).join(users_table, users_table.c.id == state.c.user_id)
                .where(users_table.c.username == owner, state.c.target_hash == target_hash)).mappings().first()
        if not row:
            return None, {}
        return row['revision'], json.loads(row['context']) if row['expires_at'] > time.time() else {}

    def enable(self, owner, target_hash):
        with self.storage._lock, self.storage._engine.begin() as conn:
            uid = conn.execute(select(line_bindings.c.user_id).join(
                users_table, users_table.c.id == line_bindings.c.user_id,
            ).where(users_table.c.username == owner, users_table.c.is_guest == 0,
                    line_bindings.c.target_hash == target_hash).with_for_update()).scalar()
            if uid is None:
                raise ValueError('請重新確認 LINE 綁定。')
            if not conn.execute(select(state.c.user_id).where(state.c.user_id == uid)).first():
                conn.execute(insert(state).values(user_id=uid, target_hash=target_hash,
                                                  revision=secrets.token_hex(16)))

    def save(self, target_hash, revision, context):
        # Compare-and-swap prevents an old question from replacing a newer selection.
        new = secrets.token_hex(16)
        with self.storage._lock, self.storage._engine.begin() as conn:
            where = (state.c.target_hash == target_hash, state.c.revision == revision)
            if context is None:
                query = delete(state).where(*where)
            else:
                query = update(state).where(*where).values(
                    revision=new, context=json.dumps(context), expires_at=time.time()+600 if context else 0)
            if conn.execute(query).rowcount != 1:
                raise ValueError('對話已更新，請重新選擇。')
        return new
