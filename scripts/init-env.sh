#!/usr/bin/env bash
# Creates .env from .env.example and fills in empty secrets. Safe to re-run: it
# never changes a value that is already set.
set -euo pipefail
cd "$(dirname "$0")/.."
[ -f .env ] || { umask 077; cp .env.example .env; echo "created .env"; }

# Add settings introduced since .env was created.
while IFS= read -r line; do
  key=${line%%=*}
  grep -q "^${key}=" .env || echo "$line" >> .env
done < <(grep -E '^[A-Z_]+=' .env.example)

random() { LC_ALL=C tr -dc 'A-Za-z0-9' < /dev/urandom | head -c "$1" || true; }
fill() { # fill KEY VALUE: set KEY only when it is empty
  if grep -q "^$1=$" .env; then
    sed "s|^$1=\$|$1=$2|" .env > .env.tmp && cat .env.tmp > .env && rm .env.tmp
  fi
}
for key in POSTGRES_PASSWORD USERS_DB_PASSWORD ORCHESTRATOR_DB_PASSWORD \
  CONTAINERS_DB_PASSWORD MONITOR_DB_PASSWORD GRAFANA_ADMIN_PASSWORD; do
  fill "$key" "$(random 32)"
done
fill BOOTSTRAP_OPERATOR_API_KEY "cms_$(random 8)_$(random 32)"
if grep -q '^DOCKER_GID=$' .env; then
  # Ask from inside a container: on Docker Desktop the socket lives in a VM.
  fill DOCKER_GID "$(docker run --rm -v /var/run/docker.sock:/s busybox:1.37 stat -c %g /s)"
fi
