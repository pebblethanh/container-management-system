#!/usr/bin/env bash
# Waits until every service reports ready. The images are distroless, so
# readiness is checked from the host rather than by a Compose healthcheck.
set -euo pipefail
deadline=$((SECONDS + ${1:-120}))
for svc in gateway:9100 user-service:9101 orchestrator:9102 container-service:9103 monitor-service:9104; do
  until curl -fsS "http://127.0.0.1:${svc#*:}/readyz" >/dev/null 2>&1; do
    if ((SECONDS > deadline)); then echo "${svc%:*} is not ready; see: make logs" >&2; exit 1; fi
    sleep 0.5
  done
done
echo "all services ready"
