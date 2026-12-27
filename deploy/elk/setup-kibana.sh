#!/bin/bash
# Imports the data view and the saved searches. Runs once per `make up`.
set -euo pipefail
curl -fsS -X POST 'http://kibana:5601/api/saved_objects/_import?overwrite=true' \
  -H 'kbn-xsrf: true' --form file=@/setup/saved-objects.ndjson
echo
curl -fsS -X POST 'http://kibana:5601/api/kibana/settings' -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
  -d '{"changes": {"defaultIndex": "cms-logs"}}' >/dev/null
