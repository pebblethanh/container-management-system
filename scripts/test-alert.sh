#!/usr/bin/env bash
# Sends a test alert through Alertmanager and reports whether Discord took it.
set -euo pipefail
cd "$(dirname "$0")/.."
grep -qE '^DISCORD_WEBHOOK_URL=.+' .env || { echo "DISCORD_WEBHOOK_URL is empty in .env; see README, Alerts on Discord" >&2; exit 1; }
am=http://localhost:9093
# metric NAME: the counter's value for Discord, all failure reasons added up
metric() { curl -fsS "$am/metrics" | awk -v n="$1" 'index($0, n "{") == 1 && /integration="discord"/ {s += $NF} END {print s + 0}'; }
before=$(metric alertmanager_notification_requests_total)
failed=$(metric alertmanager_notification_requests_failed_total)
now=$(date +%s)
curl -fsS "$am/api/v2/alerts" -H 'Content-Type: application/json' -d "[{
  \"labels\": {\"alertname\": \"TestAlert\", \"severity\": \"critical\", \"test_id\": \"$now\"},
  \"annotations\": {\"summary\": \"This is a test\", \"description\": \"Alerts from the container management system arrive here.\"}}]"
echo "sent a test alert, waiting for Alertmanager to deliver it"
for _ in $(seq 30); do
  sleep 1
  [ "$(metric alertmanager_notification_requests_total)" != "$before" ] || continue
  if [ "$(metric alertmanager_notification_requests_failed_total)" != "$failed" ]; then
    echo "Discord did not accept it. Is DISCORD_WEBHOOK_URL right? After changing it run: make up" >&2; exit 1
  fi
  echo "Discord accepted it: look at your channel. It is reported as resolved in about 5 minutes."; exit 0
done
echo "nothing was sent within 30 s. Did you run make up after setting DISCORD_WEBHOOK_URL?" >&2; exit 1
