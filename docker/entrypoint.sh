#!/usr/bin/env bash
# Starts the pipeline inside the container. Everything is set through environment variables (see DEPLOY_GCP.md).
set -euo pipefail
cd /app

# 1. Secrets. Cloud Run mounts each secret as a read-only file; the collectors rewrite their session files, so
#    copy them into writable places first.
copy_secret() { [ -f "$1" ] && cp "$1" "$2" && chmod 600 "$2" && echo "secret: $2 loaded" || true; }
mkdir -p /app/auth
copy_secret /secrets/accounts/accounts.json   /app/accounts.json
copy_secret /secrets/instagram/instagram_auth.json /app/auth/instagram_auth.json
copy_secret /secrets/reddit/reddit_auth.json  /app/auth/reddit_auth.json
copy_secret /secrets/x/x_auth.json            /app/auth/x_auth.json

# 2. A screen for Chrome (unless true headless mode is chosen).
if [ "${SCRAPER_HEADLESS:-0}" != "1" ]; then
  Xvfb :99 -screen 0 1366x900x24 -nolisten tcp >/dev/null 2>&1 &
  export DISPLAY=:99
  for _ in $(seq 1 50); do [ -e /tmp/.X11-unix/X99 ] && break; sleep 0.1; done
fi

# 3. Arguments.
args=(up --no-browser --host 0.0.0.0 --port "${PORT:-8080}")
if [ -n "${PIPELINE_TOPICS:-}" ]; then          # topics separated by |
  printf '%s\n' "${PIPELINE_TOPICS//|/$'\n'}" > /tmp/topics.txt
  args+=(--topics-file /tmp/topics.txt)
fi
[ -n "${PIPELINE_FROM:-}" ] && args+=(--from "$PIPELINE_FROM")
[ -n "${PIPELINE_TO:-}" ]   && args+=(--to "$PIPELINE_TO")
[ -n "${PIPELINE_DAYS:-}" ] && args+=(--days "$PIPELINE_DAYS")
[ "${PIPELINE_CONTINUOUS:-0}" = "1" ]     && args+=(--continuous)
[ "${PIPELINE_EXIT_WHEN_DONE:-0}" = "1" ] && args+=(--exit-when-done)
[ "${PIPELINE_RESUME:-0}" = "1" ]         && args+=(--resume)

echo "starting: python -m pipeline ${args[*]}"
exec python -m pipeline "${args[@]}"
