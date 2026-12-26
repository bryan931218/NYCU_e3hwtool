"""Serve frontend-owned assets with the same URLs in every environment."""

import hashlib

from flask import abort, request, send_from_directory

from .security import production_mode
from jinja2 import FileSystemLoader, PrefixLoader
from .paths import FRONTEND_ROOT, FRONTEND_OWNERS
from .input_security import safe_link
from .services.account_labels import account_label


def configure_frontend(app):
    app.jinja_env.filters["safe_link"] = safe_link
    app.jinja_env.filters["account_label"] = account_label
    app.jinja_loader = PrefixLoader(
        {
            owner: FileSystemLoader(FRONTEND_ROOT / owner / "templates")
            for owner in FRONTEND_OWNERS
        }
    )


def public_bundle():
    """One version for the dependency graph, including relative module imports."""
    digest = hashlib.sha256()
    paths = set()
    for owner in ("assignments", "shared"):
        root = FRONTEND_ROOT / owner / "static"
        for pattern in ("js/**/*", "css/**/*", "icons/**/*", "vendor/lucide-calendar/**/*", "vendor/fullcalendar-*.min.js"):
            for path in sorted(root.glob(pattern)):
                if path.suffix not in {".css", ".js", ".svg"} or not path.is_file():
                    continue
                name = owner + "/" + path.relative_to(root).as_posix()
                paths.add(name)
                digest.update(name.encode())
                digest.update(hashlib.sha256(path.read_bytes()).digest())
    return digest.hexdigest()[:16], paths


def register_frontend_assets(app):
    version, public_files = public_bundle() if production_mode() else (None, set())

    packed = {"assignments/css/instant.css", "assignments/js/workbench/instant.js"}
    app.jinja_env.globals["workbench_built"] = packed <= public_files
    page_bundles = {"assignments/js/instant-" + name + ".js"
                    for name in ("course-files", "course-announcements", "timetable", "course-hub")}
    app.jinja_env.globals["course_pages_built"] = page_bundles <= public_files

    @app.url_defaults
    def version_public_assets(endpoint, values):
        if endpoint == "frontend_asset" and values.get("filename") in public_files:
            values.setdefault("asset_version", version)

    def frontend_asset(filename, asset_version=None):
        if asset_version is not None and filename not in public_files:
            abort(404)
        owner, separator, asset = filename.partition("/")
        if not separator or owner not in FRONTEND_OWNERS:
            abort(404)
        root = FRONTEND_ROOT / owner / "static"
        compressed = (filename in packed or filename in public_files) and (root / (asset + ".gz")).is_file()
        if compressed and request.accept_encodings.best_match(["gzip", "identity"]) == "gzip":
            mime = {".css": "text/css", ".js": "text/javascript", ".svg": "image/svg+xml"}[(root / asset).suffix]
            response = send_from_directory(root, asset + ".gz", mimetype=mime, max_age=0)
            response.headers["Content-Encoding"] = "gzip"
        else:
            response = send_from_directory(root, asset, max_age=0)
        if compressed:
            response.vary.add("Accept-Encoding")
        # Old links and requests spanning a rolling deploy must revalidate.
        if asset_version and asset_version == version and filename in public_files:
            response.headers["Cache-Control"] = "public, max-age=31536000, immutable"
            response.headers.pop("Expires", None)
        else:
            response.headers["Cache-Control"] = "public, no-cache, max-age=0, must-revalidate"
        return response

    app.add_url_rule("/assets/<path:filename>", "frontend_asset", frontend_asset)
    if version:
        app.add_url_rule("/assets/v-<asset_version>/<path:filename>", "frontend_asset", frontend_asset)

    def discord_cover():
        return send_from_directory(
            FRONTEND_ROOT / "study" / "static" / "discord", "e3-study-cover.png"
        )

    # Preserve URLs already published to Discord clients.
    app.add_url_rule(
        "/static/discord/e3-study-cover.png", "discord_cover", discord_cover
    )
