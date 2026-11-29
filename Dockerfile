# syntax=docker/dockerfile:1
# Base pinned by digest (python:3.12-slim, resolved 2026-11-28). Bump deliberately, not by accident.
FROM python@sha256:5b5fe805d367f8f5a359ded6ab2652b7f9a206453ee6ee789c0045ba6ec15016 AS base
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/srv
WORKDIR /srv
RUN useradd --create-home --uid 10001 ledger

# ---- runtime: only locked runtime deps + app code + migrations (no tests, no dev tools)
FROM base AS runtime
COPY requirements.lock ./
RUN pip install --require-hashes --no-deps -r requirements.lock
COPY app ./app
COPY migrations ./migrations
USER ledger
EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=3 \
  CMD ["python", "-c", "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=2).status == 200 else 1)"]
CMD ["uvicorn", "app.api:app", "--host", "0.0.0.0", "--port", "8000", "--proxy-headers", "--no-server-header"]

# ---- test: runtime + dev deps + tests + chaos script (docker build --target test)
FROM runtime AS test
USER root
COPY requirements-dev.lock ./
RUN pip install --require-hashes --no-deps -r requirements-dev.lock
COPY pyproject.toml ./
COPY tests ./tests
COPY scripts ./scripts
USER ledger
CMD ["python", "-m", "pytest", "-q"]
