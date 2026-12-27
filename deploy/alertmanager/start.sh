#!/bin/sh
# Starts Alertmanager. With DISCORD_WEBHOOK_URL set, alerts go to Discord. The
# URL is a secret (whoever has it can post), so it only goes into a private file.
set -eu
umask 077
dir=$(mktemp -d)
config=/etc/alertmanager/alertmanager.yml
if [ -n "${DISCORD_WEBHOOK_URL:-}" ]; then
  printf %s "$DISCORD_WEBHOOK_URL" > "$dir/discord_webhook_url"
  sed -e 's/receiver: ui-only/receiver: discord/' -e "s|/run/discord_webhook_url|$dir/discord_webhook_url|" \
    $config > "$dir/alertmanager.yml"
  config=$dir/alertmanager.yml
fi
unset DISCORD_WEBHOOK_URL
if [ "${1:-}" = check ]; then # for make test-rules
  amtool check-config "$config"
  shift
  for route in "$@"; do # severity=receiver
    amtool config routes test --config.file="$config" --verify.receivers="${route#*=}" severity="${route%%=*}"
  done
  exit
fi
exec alertmanager --config.file="$config" --storage.path=/alertmanager --cluster.listen-address=
