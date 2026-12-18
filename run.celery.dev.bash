#!/bin/bash

# ---------- Log level ----------
celery_log_level="INFO"
if [[ "${BENTO_DEBUG:-}" == "true" || "${BENTO_DEBUG:-}" == "True" || "${BENTO_DEBUG:-}" == "1" ]]; then
  celery_log_level="DEBUG"
fi

# ---------- Run Celery worker ----------
echo "[bento_wes] [run.celery.dev.bash] Starting Celery worker"
exec watchfiles \
  --filter python \
  --ignore-path .venv \
  --ignore-path /wes/tmp \
  --target-type command \
  "celery -q -A bento_wes.celery worker --loglevel=${celery_log_level} --pool=solo" \
  /wes
