"""Allowlisted, account-owned display and workspace preferences."""
import hashlib
import hmac
import re


def desk_storage_key(app, username):
    return hmac.new(str(app.secret_key).encode(), str(username).encode(), hashlib.sha256).hexdigest()[:24]


THEME = {"e3_theme": ("dark", "light")}
STUDY = {**THEME, "e3-study-plan-video-summary-open": ("0", "1"), "e3RecallReviewMode": ("list", "focus")}
DISPLAY = {
    **THEME, "e3_palette": ("lake", "ocean", "iris", "rose", "amber", "pine"),
    "e3_nav_collapsed": ("0", "1"), "density": ("normal", "compact"), "tour": ("done",),
}
TERM = r"(?:[0-9]{2,3}-(?:1|2|summer)|other)"
COURSE = r"[1-9][0-9]{0,9}"
TIME = r"(?:[01][0-9]|2[0-3]):[0-5][0-9]"
TILES = {"banner", "agenda", "today", "messages", "courses", "recent", "saved",
         "exams", "deadlines", "scores", "month"}


class ScheduleConflict(Exception):
    """An edit was made against an outdated timetable."""


def require(valid):
    if not valid:
        raise ValueError("Invalid setting")


def validate(key, value, study):
    options = STUDY if study else DISPLAY
    if key in options:
        require(value in options[key])
    elif study:
        raise ValueError("Unknown study preference")
    elif key == "e3_seen_announcements":
        require(isinstance(value, str) and re.fullmatch(r"[\w.-]{1,96}", value))
    elif key == "layout":
        if isinstance(value, dict):
            require(value.keys() <= {"tiles", "fill", "compact"})
            require(all(type(value.get(k, False)) is bool for k in ("fill", "compact")))
            value = value.get("tiles")
        require(isinstance(value, list) and len(value) <= 24)
        for tile in value:
            require(isinstance(tile, dict) and tile.keys() <= {"id", "span", "off"})
            require(tile.get("id") in TILES and tile.get("span") in (2, 3, 4, 6))
            require(type(tile.get("off", False)) is bool)
    elif re.fullmatch("weekly:" + TERM, key):
        require(isinstance(value, dict) and value.keys() <= {"slots", "hidden", "pins"})
        for field in value.values():
            require(isinstance(field, list) and len(field) <= 200)
        for pin in value.get("pins", []):
            require(re.fullmatch(COURSE, pin))
        for hidden in value.get("hidden", []):
            require(re.fullmatch(COURSE + r"\|[0-6]\|" + TIME + r"\|" + TIME, hidden))
        for slot in value.get("slots", []):
            require(isinstance(slot, dict) and slot.keys() <= {"course", "start", "end", "day", "room", "automatic"})
            require(re.fullmatch(COURSE, slot["course"]))
            require(type(slot["day"]) is int and slot["day"] in range(7))
            require(re.fullmatch(TIME, slot["start"]) and re.fullmatch(TIME, slot["end"]) and slot["start"] < slot["end"])
            require(isinstance(slot["room"], str) and len(slot["room"]) <= 40 and "\x00" not in slot["room"])
            require(type(slot.get("automatic", False)) is bool)
    elif re.fullmatch("saved:" + TERM + ":" + COURSE, key):
        # A bookmark is an opaque reference, timestamp and optional assignment ID.
        require(isinstance(value, dict) and len(value) <= 500)
        for ref, pair in value.items():
            require(re.fullmatch(r"[a-f0-9]{24}", ref) and isinstance(pair, list) and len(pair) == 2)
            require(all(type(n) is int and 0 <= n <= 8640000000000000 for n in pair))
    else:
        raise ValueError("Unknown preference")


def patch_preferences(settings, changes, study):
    require(isinstance(changes, dict) and 0 < len(changes) <= 64)
    result = {}
    for key, patch in changes.items():
        require(isinstance(patch, dict) and patch.keys() <= {"before", "value", "import"})
        value = patch["value"]
        validate(key, value, study)
        old = settings.get(key)
        before = patch.get("before")
        if before is not None:
            validate(key, before, study)
        if patch.get("import") and old is not None:
            value = old
        elif key.startswith("saved:"):
            merged = dict(old or {})
            for ref in (before or {}).keys() - value.keys():
                merged.pop(ref, None)
            merged.update({ref: pair for ref, pair in value.items() if (before or {}).get(ref) != pair})
            value = merged
        elif key.startswith("weekly:"):
            # Pinning in one tab must not revert a schedule edit on another device.
            merged = dict(old or {})
            for field, items in value.items():
                previous = (before or {}).get(field, [])
                if items == previous:
                    continue
                if field == "slots":
                    # An automatic refresh on an older page cannot erase manual changes.
                    if merged.get(field, []) not in (previous, items):
                        raise ScheduleConflict
                    merged[field] = items
                else:
                    removed = set(previous) - set(items)
                    kept = [x for x in merged.get(field, []) if x not in removed]
                    merged[field] = kept + [x for x in items if x not in previous and x not in kept]
            value = merged
        validate(key, value, study)
        result[key] = settings[key] = value
    return result
