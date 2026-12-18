#!/bin/bash

# ---------- Defaults ----------
: "${INTERNAL_PORT:=5000}"                # Container port
: "${HOST:=0.0.0.0}"                      # Bind host
: "${APP_FACTORY:=bento_wes.app_factory:create_app}"      # ASGI app import path (module:var)
: "${WEB_CONCURRENCY:=}"                  # If empty, we auto-calc below
: "${UVICORN_EXTRA:=}"                    # Extra flags, e.g. "--http h11" or "--lifespan on"

# ---------- Log levels ----------
uvicorn_log_level="info"
dev_reload_flag=""
if [[ "${BENTO_DEBUG:-}" == "true" || "${BENTO_DEBUG:-}" == "True" || "${BENTO_DEBUG:-}" == "1" ]]; then
  uvicorn_log_level="debug"
  dev_reload_flag="--reload"
fi

# ---------- Worker count (ASGI) ----------
if [[ -z "${WEB_CONCURRENCY}" ]]; then
  # Common heuristic: 2 * CPU + 1
  CPU_COUNT="$(nproc --all || echo 1)"
  WEB_CONCURRENCY="$(( 2 * CPU_COUNT + 1 ))"
fi

# ---------- FastAPI (ASGI) with Uvicorn ----------
echo "[bento_wes] [run.bash] Starting Uvicorn (factory: ${APP_FACTORY})"
exec python -Xfrozen_modules=off -m uvicorn "${APP_FACTORY}" \
  --factory \
  --host "${HOST}" \
  --port "${INTERNAL_PORT}" \
  --workers "${WEB_CONCURRENCY}" \
  --log-level "${uvicorn_log_level}" \
  --timeout-keep-alive 65 \
  --proxy-headers \
  ${dev_reload_flag} \
  ${UVICORN_EXTRA}
