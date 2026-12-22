"""E3 assignment dashboard entry route."""

import posixpath
import re
import zlib
from functools import lru_cache

from flask import abort, g, render_template, request, send_file
from e3_tracker.assignments.services.google_calendar import GOOGLE_CALENDAR_SCOPE
from e3_tracker.assignments.services.e3_navigation_extension import (
    EXTENSION_FILES, build_extension_archive, extension_details, official_store_url,
)


def _gzip_dashboard(data):
    # Never share a compression dictionary between a request secret and page
    # content. Reset both before and after each nonce / signed form token.
    secrets = [re.escape(value.encode()) for value in
               (g.get("csp_nonce"), g.get("csrf_token")) if value]
    parts = re.split(b"(" + b"|".join(secrets) + b")", data) if secrets else [data]
    stream = zlib.compressobj(level=3, wbits=31)
    chunks = []
    for part in parts:
        if chunks:
            chunks.append(stream.flush(zlib.Z_FULL_FLUSH))
        chunks.append(stream.compress(part))
    return b"".join(chunks) + stream.flush()


def register_dashboard_routes(
    *,
    app,
    current_user,
    HOME_TEMPLATE,
    WEB_TEMPLATE,
    _build_dashboard_context,
    usage_stats,
    current_stats_version,
    app_home_url,
    support_email
):
    # Cache compiled template code, never a user's rendered page or context.
    @lru_cache(maxsize=2)
    def compiled_dashboard(source):
        return app.jinja_env.from_string(source)

    private_extension_assets = {
        ('assignments/e3-navigation-extension/' + name).casefold()
        for name in EXTENSION_FILES
        if name != 'guide.css' and not name.startswith('icons/')
    }

    def is_private_extension_request():
        filename = (request.view_args or {}).get('filename', '')
        normalized = posixpath.normpath(filename.replace('\\', '/')).casefold()
        return request.endpoint in {'e3_navigation_extension', 'e3_navigation_extension_download'} or (
            request.endpoint == 'frontend_asset' and normalized in private_extension_assets
        )

    @app.before_request
    def restrict_e3_navigation_installation():
        if not is_private_extension_request():
            return
        user = current_user()
        if not user or not user.get('is_admin') or user.get('is_guest'):
            abort(403)

    @app.after_request
    def private_e3_navigation_response(response):
        if is_private_extension_request():
            response.headers['Cache-Control'] = 'private, no-store'
        return response

    @app.after_request
    def encode_dashboard(response):
        # Runs after analytics injection. Keep private pages out of every cache.
        if (request.endpoint not in {"index", "assignment_snapshot"} or response.status_code != 200
                or response.mimetype != "text/html" or response.is_streamed
                or "Content-Encoding" in response.headers):
            return response
        response.vary.add("Accept-Encoding")
        if (request.accept_encodings.best_match(["gzip", "identity"]) == "gzip"
                and (response.content_length or 0) > 2048):
            data = response.get_data()
            packed = _gzip_dashboard(data)
            if len(packed) < len(data):
                response.set_data(packed)
                response.headers["Content-Encoding"] = "gzip"
        return response

    @app.get("/e3-auto-navigation")
    def e3_navigation_extension():
        return render_template("assignments/pages/e3_navigation_extension.html",
            extension=extension_details(),
            chrome_store_url=official_store_url(app.config.get("E3_CHROME_EXTENSION_URL"), "chrome"),
            edge_store_url=official_store_url(app.config.get("E3_EDGE_EXTENSION_URL"), "edge"))

    @app.get("/e3-auto-navigation/privacy")
    def e3_navigation_extension_privacy():
        user = current_user()
        return render_template("assignments/pages/e3_navigation_extension_privacy.html",
                               support_email=support_email,
                               can_install=bool(user and user.get('is_admin') and not user.get('is_guest')))

    @app.get("/e3-auto-navigation/download")
    def e3_navigation_extension_download():
        return send_file(build_extension_archive(), mimetype="application/zip", as_attachment=True,
                         download_name="e3-auto-navigation.zip", max_age=0)

    @app.get("/api/assignments/snapshot")
    def assignment_snapshot():
        user = current_user()
        if not user:
            abort(401)
        context = _build_dashboard_context(user, snapshot=True)
        return render_template(compiled_dashboard(WEB_TEMPLATE), **context, snapshot_only=True)

    @app.route("/", methods=["GET"])
    def index():
        user = current_user()
        if not user:
            return render_template(
                compiled_dashboard(HOME_TEMPLATE),
                stats=usage_stats(),
                stats_version=current_stats_version(),
                google_scope=GOOGLE_CALENDAR_SCOPE,
                app_home_url=app_home_url,
                support_email=support_email,
            )
        context = _build_dashboard_context(user)
        return render_template(
            compiled_dashboard(WEB_TEMPLATE),
            **context,
            app_home_url=app_home_url,
            support_email=support_email,
        )
