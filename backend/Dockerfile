# syntax=docker/dockerfile:1
# DEPLOY-2: dva targety ze STEJNÉHO Dockerfile.
#   dev  — docker-compose.yml (bind mount zdrojáků, uvicorn --reload, pytest v image)
#   prod — docker-compose.prod.yml (jediný immutable image pro API, worker, beat i migrate;
#          non-root, bez build nástrojů, bez testů, bez --reload)

# ---------------------------------------------------------------- base
# Pin base image (ticket Pillow 13): python 3.12.15, digest stejný jako base dosavadního bench/prod image.
FROM python:3.12.15-slim@sha256:a0f57064cbdcd6285fa45f51237ab0b35ea8ebaed06a1f5973e89e19dfb86704 AS base
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app

# ---------------------------------------------------------------- dev (beze změny chování)
FROM base AS dev
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc libpq-dev curl \
    && rm -rf /var/lib/apt/lists/*
COPY requirements.txt requirements-dev.txt ./
RUN pip install --no-cache-dir -r requirements-dev.txt
COPY . .
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--reload"]

# ---------------------------------------------------------------- prod: build venv
FROM base AS prod-deps
RUN python -m venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# ---------------------------------------------------------------- prod: runtime
FROM base AS prod
RUN groupadd --system --gid 10001 app \
    && useradd --system --uid 10001 --gid app --home-dir /app --no-create-home --shell /usr/sbin/nologin app \
    && mkdir -p /var/lib/celery \
    && chown app:app /var/lib/celery
COPY --from=prod-deps /opt/venv /opt/venv
ENV PATH=/opt/venv/bin:$PATH \
    ENVIRONMENT=production
# Jen runtime zdrojáky (root-owned, pro app user read-only). Žádné testy, .env, schedule soubory.
COPY alembic.ini ./
COPY alembic ./alembic
COPY app ./app
USER app
EXPOSE 8000
# Proxy headers přijímá uvicorn jen od IP v $FORWARDED_ALLOW_IPS (compose: statická IP Caddy),
# počet procesů z $WEB_CONCURRENCY.
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--proxy-headers", "--no-server-header"]

# ---------------------------------------------------------------- bench (jen perf měření, stack esl-bench)
# 8A-2B-12B: perf gate měří ve STEJNÉM image i starší varianty kódu (P, B, H); ty ještě importují python-jose,
# kterou aplikace od 12B nepoužívá (PyJWT). Knihovna je proto jen v tomto targetu — produkční ani vývojový image
# ji neobsahuje a měřená varianta N ji neimportuje.
FROM prod AS bench
USER root
RUN /opt/venv/bin/pip install --no-cache-dir "python-jose[cryptography]==3.5.0"
USER app
