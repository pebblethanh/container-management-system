#!/usr/bin/env bash
# Shows the system at work on a running stack (make up): creates containers,
# shows a failed request being undone, crashes a container, and follows its SLA
# from "met" to a firing alert. Deletes what it created at the end.
#   FAST=1   do not wait the 5 to 7 minutes until the alert fires
set -euo pipefail
cd "$(dirname "$0")/.."
for tool in curl jq docker; do command -v "$tool" >/dev/null || { echo "please install $tool" >&2; exit 1; }; done
set -a; . ./.env; set +a
api=http://localhost:$GATEWAY_PORT/v1
curl -fsS "http://localhost:$GATEWAY_PORT/healthz" >/dev/null || { echo "the stack is not running: make up" >&2; exit 1; }

say() { printf '\n\033[1m%s\033[0m\n' "$*"; }
# The key goes through a file descriptor, so it does not appear in `ps`.
call() { local method=$1 path=$2; shift 2; curl -fsS -X "$method" -H @<(echo "X-API-Key: $key") "$api$path" "$@"; }
create() { call POST /containers -H 'Content-Type: application/json' -d "$1"; }
finish() { # finish SAGA_ID: wait until the saga ends, then print its steps
  local s
  while s=$(call GET "/sagas/$1"); [[ $(jq -r .status <<<"$s") =~ RUNNING_STEP|COMPENSATING ]]; do sleep 0.3; done
  jq -r '(.steps[] | "  \(.direction)\t\(.name)\t\(.status)"), "  => \(.status) \(.error // "")"' <<<"$s"
}
cleanup() {
  say "Cleaning up"
  for id in $(call GET /containers | jq -r '.containers[].id'); do
    call DELETE "/containers/$id" >/dev/null && echo "  deleting $id"
  done
}

say "1. The operator creates a user who may run 3 containers"
key=$BOOTSTRAP_OPERATOR_API_KEY
key=$(call POST /admin/users -H 'Content-Type: application/json' \
  -d "{\"email\":\"demo-$(date +%s)@example.com\",\"quota\":{\"max_containers\":3,\"max_cpu_millis\":2000,\"max_memory_mib\":1024}}" | jq -r .key.api_key)
trap cleanup EXIT
echo "  done; its API key is used from here on"

web='"image":"nginx:1.27-alpine","cpu_millis":100,"memory_mib":64,"health_path":"/","ports":[{"container":80}]'
say "2. Two containers start, each through a saga across three services"
r=$(create "{\"name\":\"shop\",$web}"); finish "$(jq -r .saga_id <<<"$r")"
r=$(create "{\"name\":\"fragile\",\"restart_policy\":\"no\",$web}"); finish "$(jq -r .saga_id <<<"$r")"
fragile=$(jq -r .container_id <<<"$r")
call GET /containers | jq -r '.containers[] | "  \(.name)\t\(.state)\thttp://localhost:\(.ports[0].host)"'

say "3. An image that does not exist: the saga undoes what it did"
r=$(create '{"name":"typo","image":"nginx:no-such-tag","cpu_millis":100,"memory_mib":64}'); finish "$(jq -r .saga_id <<<"$r")"
echo "  containers in the quota: $(call GET /me/quota | jq .usage.containers) (the failed one is not counted)"

say "4. Uptime of 'fragile' once it has been probed"
uptime() { call GET "/containers/$fragile/uptime"; }
until [ "$(uptime | jq .samples)" -ge 2 ]; do sleep 1; done
uptime | jq -c '{uptime_percent, sla_target, status, downtime_minutes}' | sed 's/^/  /'

say "5. 'fragile' crashes"
docker kill "cms-$fragile" >/dev/null
crashed=$SECONDS
until [ "$(uptime | jq -r .status)" = breached ]; do sleep 0.5; done
echo "  noticed within $((SECONDS - crashed)) s:"
uptime | jq -c '{uptime_percent, sla_target, status, downtime_minutes}' | sed 's/^/  /'

say "Have a look"
cat <<TXT
  Web page     http://localhost:$GATEWAY_PORT (sign in with BOOTSTRAP_OPERATOR_API_KEY from .env)
  Swagger UI   http://localhost:$GATEWAY_PORT/docs
  Dashboards   http://localhost:3000/dashboards
  Alerts       http://localhost:9090/alerts and http://localhost:9093
  Logs         http://localhost:5601/app/discover (saved search "CMS: one saga across services")
TXT
[ -z "${FAST:-}" ] || exit 0

say "6. Two alerts: ContainerDown after a minute, SLABreached once the breach has lasted 3 min 30 s"
firing() { curl -fsS http://localhost:9093/api/v2/alerts | jq -e --arg id "$fragile" --arg name "$1" 'any(.[]; .labels.alertname == $name and .labels.container_id == $id)' >/dev/null; }
for alert in ContainerDown SLABreached; do
  until firing "$alert"; do
    if ((SECONDS - crashed > 600)); then echo "  no $alert after 10 minutes; is Prometheus running (make up)?" >&2; exit 1; fi
    printf '\r  waiting, %d s since the crash ' $((SECONDS - crashed)); sleep 2
  done
  printf '\r  %s in Alertmanager %d s after the crash\n' "$alert" $((SECONDS - crashed))
done
