#!/bin/bash
set -euo pipefail

# ---------- Dev install ----------
/poetry_user_install_dev.bash

# ---------- Defaults ----------
: "${INTERNAL_PORT:=5000}"                               # API port
: "${HOST:=0.0.0.0}"                                     # Bind host
: "${DEBUGGER_PORT:=5680}"                               # debugpy port
: "${APP_FACTORY:=bento_wes.app_factory:create_app}"     # "module.path:factory_fn"
: "${UVICORN_EXTRA:=}"                                   # e.g. "--lifespan on"

# ---------- Temp dir ----------
mkdir -p /wes/tmp

# ---------- Log levels ----------
uvicorn_log_level="info"
if [[ "${BENTO_DEBUG:-}" == "true" || "${BENTO_DEBUG:-}" == "True" || "${BENTO_DEBUG:-}" == "1" ]]; then
  uvicorn_log_level="debug"
fi

# ---------- ASGI server (Uvicorn --factory + debugpy) ----------
echo "[bento_wes] [entrypoint-dev] Starting Uvicorn (factory: ${APP_FACTORY}, reload enabled)"
exec python -Xfrozen_modules=off -m debugpy --listen "0.0.0.0:${DEBUGGER_PORT}" -m uvicorn \
  "${APP_FACTORY}" \
  --factory \
  --host "${HOST}" \
  --port "${INTERNAL_PORT}" \
  --workers 1 \
  --reload \
  --log-level "${uvicorn_log_level}" \
  --timeout-keep-alive 65 \
  --proxy-headers \
  ${UVICORN_EXTRA}
