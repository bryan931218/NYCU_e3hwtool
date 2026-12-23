FROM node:22-bookworm-slim AS node_runtime
FROM node_runtime AS workbench_build
WORKDIR /ui
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci --ignore-scripts --no-audit --no-fund
COPY frontend/build-workbench.mjs ./
COPY frontend/assignments/ ./assignments/
COPY frontend/shared/static/css/ ./shared/static/css/
RUN node build-workbench.mjs

FROM python:3.12-bookworm

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright

COPY --from=node_runtime /usr/local/bin/node /usr/local/bin/node
RUN apt-get update && apt-get install -y --no-install-recommends git libjpeg-dev zlib1g-dev libwebp-dev libfreetype6-dev libtiff-dev libopenjp2-7-dev liblcms2-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY requirements.txt requirements-build.txt requirements-security-constraints.txt ./
RUN python -m pip install -r requirements-build.txt \
    && python -m pip install -r requirements.txt \
    && python -c 'from PIL import features; assert all(features.check(codec) for codec in ("jpg", "zlib", "webp", "freetype2"))' \
    && python -m playwright install --with-deps --only-shell chromium
COPY backend/tools/build_line_encoder.py backend/tools/
COPY backend/e3_tracker/assignments/domain/line_semantics.py backend/e3_tracker/assignments/domain/
RUN python backend/tools/build_line_encoder.py
COPY backend/tools/build_line_pdf.py backend/tools/
RUN python backend/tools/build_line_pdf.py
RUN apt-get update && apt-get install -y --no-install-recommends \
    libreoffice-impress-nogui libreoffice-writer-nogui fonts-noto-cjk fonts-crosextra-carlito python3-seccomp \
    && rm -rf /var/lib/apt/lists/*
RUN useradd --system --no-create-home --shell /usr/sbin/nologin e3preview
COPY . .
COPY --from=workbench_build /ui/assignments/static/js/workbench/instant.js* frontend/assignments/static/js/workbench/
COPY --from=workbench_build /ui/assignments/static/js/instant-*.js frontend/assignments/static/js/
COPY --from=workbench_build /ui/assignments/static/css/instant.css* frontend/assignments/static/css/
RUN find frontend/assignments/static/js frontend/assignments/static/css frontend/assignments/static/vendor \
    frontend/shared/static/js frontend/shared/static/css -type f -size +1024c \
    \( -name '*.js' -o -name '*.css' -o -name '*.svg' \) -exec gzip -6 -knf {} +
CMD ["sh", "-c", "exec gunicorn --chdir backend --bind 0.0.0.0:${PORT:-8000} --workers 1 --threads 8 --timeout 240 wsgi:app"]
