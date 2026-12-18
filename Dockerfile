# Web Scraping Pipeline for Google Cloud Run (also runs on any Docker host).
# Build:  gcloud run deploy web-scraping --source .   (see DEPLOY_GCP.md)
FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONUTF8=1 \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright \
    PIPELINE_SERVER_MODE=1 \
    PIPELINE_DATA_DIR=/tmp/data \
    SCRAPER_HEADLESS=0

WORKDIR /app

# tini reaps Chrome's leftover processes and passes stop signals on; xvfb gives Chrome a virtual screen.
RUN apt-get update \
    && apt-get install -y --no-install-recommends tini xvfb xauth ca-certificates fonts-noto-core fonts-noto-color-emoji \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt \
    && playwright install --with-deps chrome chromium \
    && chmod -R a+rX /ms-playwright

COPY . .
RUN sed -i 's/\r$//' docker/entrypoint.sh && chmod +x docker/entrypoint.sh \
    && useradd --create-home --uid 1000 app \
    && mkdir -p /app/auth /tmp/data \
    && chown -R app:app /app /tmp/data
USER app

# Cloud Run sends traffic to $PORT (8080 by default); the entrypoint binds the dashboard to it.
EXPOSE 8080
ENTRYPOINT ["/usr/bin/tini", "--", "/app/docker/entrypoint.sh"]
