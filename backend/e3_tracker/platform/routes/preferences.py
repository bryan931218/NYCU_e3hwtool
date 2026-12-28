"""Render settings with the initial HTML. Never accept an account selector."""
from flask import request, session

from ..services.preferences import STUDY, THEME, ScheduleConflict, desk_storage_key, patch_preferences


def register_preferences(app, storage, current_user, is_study_request):
    def owner():
        user = current_user() if session.get("session_token") else None
        if not user or user.get("is_guest"):
            return None
        if is_study_request(request.path) and not user.get("is_admin"):
            return None
        return user["username"]

    @app.template_global()
    def account_settings():
        name = owner()
        if not name:
            return None
        study = is_study_request(request.path)
        values = storage.interface_preferences(name)
        if study:
            values = {k: v for k, v in values.items() if k in STUDY}
        else:
            values = {k: v for k, v in values.items() if k not in STUDY or k in THEME}
        return {"scope": desk_storage_key(app, name), "values": values,
                "url": "/study-progress/account-settings" if study else "/api/account-settings"}

    @app.post("/api/account-settings")
    @app.post("/study-progress/account-settings")
    def save_account_settings():
        name = owner()
        if not name or request.args:
            return {"ok": False}, 403
        if (request.content_length or 0) > 64000:
            return {"ok": False}, 413
        body = request.get_json(silent=True)
        if not isinstance(body, dict) or set(body) != {"scope", "changes"}:
            return {"ok": False}, 400
        if body["scope"] != desk_storage_key(app, name):
            return {"ok": False}, 403
        study = is_study_request(request.path)
        try:
            changed = storage.update_interface_preferences(name, lambda settings:
                patch_preferences(settings, body["changes"], study))
        except (KeyError, TypeError, ValueError, OverflowError):
            return {"ok": False}, 400
        except ScheduleConflict:
            return {"ok": False}, 409
        return {"ok": True, "values": changed}
