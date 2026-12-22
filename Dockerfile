FROM node:22-bookworm-slim AS node_runtime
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
CMD ["sh", "-c", "exec gunicorn --chdir backend --bind 0.0.0.0:${PORT:-8000} --workers 1 --threads 8 --timeout 240 wsgi:app"]
